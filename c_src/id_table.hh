#ifndef ERLAV_ID_TABLE_HH
#define ERLAV_ID_TABLE_HH

#include <atomic>
#include <cstddef>

// Lock-free lookup of registered schemas/projections by id (#129).
//
// Ids are assigned sequentially from 1 and entries are never removed or
// replaced, so a lookup only needs to see a fully published pointer. Every
// encode/decode call used to take a std::shared_lock on the global registry
// mutex for this; a shared lock still writes the lock word, so all schedulers
// contended on one cache line and throughput fell as callers were added.
//
// Entries live in chunks of CHUNK pointers, allocated on first use, so the
// table grows with the number of ids instead of having a fixed size. Writers
// (publish) must be serialised by the caller -- erlav holds the registry's
// unique lock -- and readers (find) take no lock: they acquire-load the chunk
// pointer and then the entry, pairing with publish's release stores. Chunks
// are never freed, like the entries they point to.
template <typename T>
class IdTable {
  public:
    static constexpr size_t CHUNK_BITS = 8;
    static constexpr size_t CHUNK = size_t{1} << CHUNK_BITS;
    static constexpr size_t MAX_CHUNKS = 4096;
    // Ids at or above this are not stored; find() returns nullptr for them
    // and callers fall back to the locked registry. 2^20 ids is far more
    // than any real number of schemas.
    static constexpr size_t MAX_IDS = CHUNK * MAX_CHUNKS;

    IdTable() {
        for (auto& c : chunks_) c.store(nullptr, std::memory_order_relaxed);
    }
    IdTable(const IdTable&) = delete;
    IdTable& operator=(const IdTable&) = delete;

    // Caller serialises all publish() calls. Returns false (and stores
    // nothing) for an id outside [1, MAX_IDS) or if a chunk cannot be
    // allocated; the entry is then only reachable through the locked path.
    bool publish(int id, T* value) {
        if (id <= 0 || static_cast<size_t>(id) >= MAX_IDS) return false;
        const size_t c = static_cast<size_t>(id) >> CHUNK_BITS;
        std::atomic<T*>* chunk = chunks_[c].load(std::memory_order_relaxed);
        if (chunk == nullptr) {
            chunk = new (std::nothrow) std::atomic<T*>[CHUNK];
            if (chunk == nullptr) return false;
            for (size_t i = 0; i < CHUNK; i++) {
                chunk[i].store(nullptr, std::memory_order_relaxed);
            }
            chunks_[c].store(chunk, std::memory_order_release);
        }
        chunk[static_cast<size_t>(id) & (CHUNK - 1)].store(value, std::memory_order_release);
        return true;
    }

    // Lock-free. nullptr if the id was never published (unknown, or out of
    // range).
    T* find(int id) const {
        if (id <= 0 || static_cast<size_t>(id) >= MAX_IDS) return nullptr;
        const std::atomic<T*>* chunk =
            chunks_[static_cast<size_t>(id) >> CHUNK_BITS].load(std::memory_order_acquire);
        if (chunk == nullptr) return nullptr;
        return chunk[static_cast<size_t>(id) & (CHUNK - 1)].load(std::memory_order_acquire);
    }

  private:
    std::atomic<std::atomic<T*>*> chunks_[MAX_CHUNKS];
};

#endif
