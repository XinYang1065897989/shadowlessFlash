// MultiTierRingBuffer.cxx
#include "MultiTierRingBuffer.h"

// C++11 规定：static constexpr 成员被 ODR-use 时必须有类外定义
constexpr size_t MultiTierRingBuffer::COUNT;
constexpr size_t MultiTierRingBuffer::MAX_CAP;