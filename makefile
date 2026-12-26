# ============================================================
# Makefile - C++11 | src/ → build/ | 含 zstd v1.6 静态编入
# ============================================================
# 用法：
#   make                          # 默认 release
#   make MODE=debug               # ASan 调试（业务代码；zstd 恒 O3）
#   make MODE=release -j$(nproc)  # 并行 O3 性能
#
#   make clean                    # 清理所有 MODE（debug + release）
#   make clean MODE=debug         # 只清理 debug
#   make cleanall                 # 同 make clean（兼容旧习惯）
#   make rebuild                  # clean + all
#
#   make info                     # 打印当前配置
#   make V=1                      # 显示完整编译命令
# ============================================================
CXX := g++
CC := gcc
MODE ?= release

# ---- MODE 校验 ----
ifeq ($(filter $(MODE),debug release),)
$(error MODE 必须是 debug 或 release，当前为 "$(MODE)")
endif

# ---- 目录 ----
SRC_DIR := ./src
BUILD_ROOT := ./build
BUILD_DIR := $(BUILD_ROOT)/$(MODE)
INCLUDES := -I$(SRC_DIR)

# ============================================================
# zstd v1.6（src/zstd/，编译进两个可执行文件）
# 只编 common/compress/decompress/dictBuilder 四个子目录；
# legacy/ 和 deprecated/ 不需要。
# ============================================================
ZSTD_DIR := $(SRC_DIR)/zstd
ZSTD_SRCS := $(shell find $(ZSTD_DIR)/common $(ZSTD_DIR)/compress \
                   $(ZSTD_DIR)/decompress $(ZSTD_DIR)/dictBuilder \
                   -name '*.c' 2>/dev/null)
# -DZSTD_MULTITHREAD：启用 zstd 内部线程池（为将来切 ZSTD_compress2 留路）
# zstd 恒 O3：解压在数据面热路径上，O0 慢一个数量级会把 ASan 运行
# 拖到不可用；第三方成熟代码，debug 模式也不需要编 O0。
ZSTD_CFLAGS := -O3 -DZSTD_MULTITHREAD -DZSTD_HAVE_WEAK_SYMBOLS=0
ZSTD_OBJS := $(patsubst $(ZSTD_DIR)/%.c,$(BUILD_DIR)/zstd/%.o,$(ZSTD_SRCS))

# ---- 架构检测（按编译器目标三元组，交叉编译也正确）----
TARGET_TRIPLE := $(shell $(CXX) -dumpmachine 2>/dev/null || uname -m)
ARCH := $(shell case '$(TARGET_TRIPLE)' in \
  *x86_64*|*amd64*|*i[3-6]86*) echo x86 ;; \
  *aarch64*|*arm64*) echo arm64 ;; \
  *arm*) echo arm32 ;; \
  *) echo unknown ;; esac)

# [M2] -mssse3 仅 x86 需要：定义 __SSSE3__，debug 才能编到 FEC 的
# x86 SIMD 路径。ARM 上 NEON 默认启用（aarch64 恒定义 __ARM_NEON），
# debug 天然编到 NEON 路径，无需额外 flag。
ifeq ($(ARCH),x86)
  ARCH_CXXFLAGS := -mssse3
else
  ARCH_CXXFLAGS :=
endif

# ============================================================
# 编译选项
# [M1] 公共段提取：release/debug 共享部分只写一次
# [M2] -mssse3 加入 debug：NetSender FEC 的 SIMD 路径是编译期分派
#      (#if defined(__SSSE3__))，debug 不带会静默走标量回退，
#      ASan 就检不到实际生产运行的 SIMD 代码路径。
#      ARM NEON 默认启用，无需额外 flag。
# [M3] -lpthread → -pthread：编译+链接统一（定义 _REENTRANT、
#      线程 TLS ABI），全仓 std::thread 系代码的正确姿势。
# ============================================================
COMMON_CXXFLAGS := -std=c++11 -Wall -Wextra -g -pthread $(ARCH_CXXFLAGS) -faligned-new


ifeq ($(MODE),debug)
CXXFLAGS := $(COMMON_CXXFLAGS) -O0 \
            -fsanitize=address -fno-omit-frame-pointer \
            -fno-sanitize-recover=all \
            -D_GLIBCXX_ASSERTIONS
LDFLAGS := -pthread -fsanitize=address
else
CXXFLAGS := $(COMMON_CXXFLAGS) -O3 -march=native -DNDEBUG
LDFLAGS := -pthread
endif

# ---- 依赖自动生成 ----
DEPFLAGS := -MMD -MP

# ---- 静默 / 详细模式 ----
ifeq ($(V),1)
Q :=
else
Q := @
endif

# ============================================================
# 源文件清单
# ============================================================
MAIN_SENDER_SRC := $(SRC_DIR)/MainSender.cxx
MAIN_RECEIVER_SRC := $(SRC_DIR)/MainReceiver.cxx
MAIN_SRCS := $(MAIN_SENDER_SRC) $(MAIN_RECEIVER_SRC)

ALL_SRCS := $(wildcard $(SRC_DIR)/*.cxx)
COMMON_SRCS := $(filter-out $(MAIN_SRCS),$(ALL_SRCS))
HDRS := $(wildcard $(SRC_DIR)/*.h)

# [Z1] COMMON_OBJS 追加 ZSTD_OBJS：两个链接目标都依赖它，
# zstd 自动进 sender 和 receiver，无需改链接规则
COMMON_OBJS := $(patsubst $(SRC_DIR)/%.cxx,$(BUILD_DIR)/%.o,$(COMMON_SRCS)) \
               $(ZSTD_OBJS)
OBJ_SENDER := $(patsubst $(SRC_DIR)/%.cxx,$(BUILD_DIR)/%.o,$(MAIN_SENDER_SRC))
OBJ_RECEIVER := $(patsubst $(SRC_DIR)/%.cxx,$(BUILD_DIR)/%.o,$(MAIN_RECEIVER_SRC))
DEPS := $(COMMON_OBJS:.o=.d) $(OBJ_SENDER:.o=.d) $(OBJ_RECEIVER:.o=.d)

TARGETS := $(BUILD_DIR)/sender $(BUILD_DIR)/receiver

# ============================================================
# 顶层目标
# ============================================================
.PHONY: all clean cleanall rebuild info
all: $(TARGETS)

# ============================================================
# 链接
# ============================================================
$(BUILD_DIR)/sender: $(COMMON_OBJS) $(OBJ_SENDER) | $(BUILD_DIR)
	@echo " [LD] $@ ($(MODE))"
	$(Q)$(CXX) $(CXXFLAGS) -o $@ $^ $(LDFLAGS)

$(BUILD_DIR)/receiver: $(COMMON_OBJS) $(OBJ_RECEIVER) | $(BUILD_DIR)
	@echo " [LD] $@ ($(MODE))"
	$(Q)$(CXX) $(CXXFLAGS) -o $@ $^ $(LDFLAGS)

# ============================================================
# 编译
# ============================================================
$(BUILD_DIR)/%.o: $(SRC_DIR)/%.cxx | $(BUILD_DIR)
	@echo " [CC] $<"
	$(Q)$(CXX) $(CXXFLAGS) $(INCLUDES) $(DEPFLAGS) -c -o $@ $<

# ---- [Z2] zstd 的 C 源码：用 $(CC) 而非 $(CXX) ----
# zstd 是纯 C，用 g++ 编会按 C++ 语义处理，官方不支持；
# 不继承 CXXFLAGS（无 ASan/断言/-std=c++11），单独精简 flags。
$(BUILD_DIR)/zstd/%.o: $(ZSTD_DIR)/%.c | $(BUILD_DIR)
	@mkdir -p $(dir $@)
	@echo " [CC-zstd] $<"
	$(Q)$(CC) $(ZSTD_CFLAGS) $(DEPFLAGS) -I$(ZSTD_DIR) -c -o $@ $<

$(BUILD_DIR):
	$(Q)mkdir -p $(BUILD_DIR)

# ============================================================
# 清理
#
# 语义：
# - 显式指定 MODE 时（make clean MODE=release）→ 只清该 MODE
# - 未指定 MODE 时（make clean）→ 清所有 MODE + 临时文件
# ============================================================
ifeq ($(origin MODE),command line)
clean:
	@echo " [CL] 清理 $(BUILD_DIR) 和 *.wal"
	$(Q)rm -rf $(BUILD_DIR)
	$(Q)rm -f *.wal
else
clean:
	@echo " [CL] 清理所有 build 目录 和 *.wal"
	$(Q)rm -rf $(BUILD_ROOT)
	$(Q)rm -f *.wal
endif

# 保留 cleanall 作为兼容别名
cleanall: clean
rebuild: clean all

# ============================================================
# 调试辅助
# ============================================================
info:
	@echo "MODE = $(MODE)"
	@echo "MODE origin = $(origin MODE)"
	@echo "CXX = $(CXX)"
	@echo "CC = $(CC)"
	@echo "COMMON_CXXFLAGS = $(COMMON_CXXFLAGS)"
	@echo "CXXFLAGS = $(CXXFLAGS)"
	@echo "LDFLAGS = $(LDFLAGS)"
	@echo "ZSTD_SRCS = $(words $(ZSTD_SRCS)) files"
	@echo "ZSTD_CFLAGS = $(ZSTD_CFLAGS)"
	@echo "SRC_DIR = $(SRC_DIR)"
	@echo "BUILD_ROOT = $(BUILD_ROOT)"
	@echo "BUILD_DIR = $(BUILD_DIR)"
	@echo "COMMON_SRCS = $(words $(COMMON_SRCS)) files"
	@echo "MAIN_SRCS = $(MAIN_SRCS)"
	@echo "TARGETS = $(TARGETS)"

# ============================================================
# 依赖文件加载
# ============================================================
-include $(DEPS)
