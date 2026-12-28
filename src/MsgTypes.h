// MsgTypes.h
#pragma once

#include <cstdint>
#include <string>

#include "MsgTlv.h"

// ============================================================
//  业务消息定义
//
//  加一种新消息只需三步：
//    1. 这里加 struct + bus_visit
//    2. 加一个 MSG_TYPE_xxx 常量 (只增不改，号不复用) 
//    3. 接收端 on_decode 里加一个 type 分支
//  总线代码零改动。
// ============================================================

static const uint32_t MSG_TYPE_PUB = 1;      // Publisher 压测消息

// ------------------------------------------------------------
//  字段号一旦发布就冻结：新增用新号，删除的号永久废弃。
//  解码是"按字段号拉取"，旧接收端遇到未知号会自动跳过，
//  所以"新发 + 旧收"天然兼容。
//
//  ★ 字段增删会改变线格式长度，而 Publisher 的预检只剩 4 字节余量
//     (252 / 256) 。加一个字段至少要吃掉 2 字节 (tag + varint) ，
//    加之前先算清楚，别让预检替你发现。
// ------------------------------------------------------------
struct PubMsg {
    uint64_t    seq   = 0;      // 1
    uint64_t    ts_ms = 0;      // 2
    std::string text;           // 3

    template <class V> void bus_visit(V& v) {
        v(1, seq); v(2, ts_ms); v(3, text);
    }
    template <class V> void bus_visit(V& v) const {   // 编码走这个
        v(1, seq); v(2, ts_ms); v(3, text);
    }
};