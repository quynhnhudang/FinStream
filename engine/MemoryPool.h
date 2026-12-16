#pragma once
#include <vector>
#include <cstddef>

// Fixed-size object pool. Grabs a block up front so the hot path never
// touches new/delete. acquire() returns nullptr when exhausted -- callers
// must reject the work rather than crash.
template <typename T, size_t PoolSize>
class MemoryPool {
public:
    MemoryPool() {
        storage_.resize(PoolSize);
        freeList_.reserve(PoolSize);
        for (size_t i = 0; i < PoolSize; ++i)
            freeList_.push_back(PoolSize - 1 - i);
    }

    T* acquire() {
        if (freeList_.empty()) return nullptr;
        size_t idx = freeList_.back();
        freeList_.pop_back();
        return &storage_[idx];
    }

    void release(T* ptr) {
        size_t idx = static_cast<size_t>(ptr - storage_.data());
        freeList_.push_back(idx);
    }

    size_t available() const { return freeList_.size(); }

private:
    std::vector<T> storage_;
    std::vector<size_t> freeList_;
};
