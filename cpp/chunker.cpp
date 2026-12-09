// Content-defined chunker: a C++ port of deltasync.chunking.GearChunker.
//
// Usage:  deltasync_chunker <file> <min_size> <avg_size> <max_size>
// Output: one line per chunk, in file order:  <offset> <length> <sha256 hex>
//
// It must produce exactly the same chunks as the Python version, so every
// rule below mirrors chunking.py: same gear table, same threshold, same
// min-skip and max-cut rules.

#include <openssl/evp.h>

#include <fcntl.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>

#include <array>
#include <cerrno>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>

namespace {

constexpr size_t SHA256_LEN = 32;

void sha256(const uint8_t* data, size_t len, uint8_t out[SHA256_LEN]) {
    unsigned int out_len = 0;
    if (EVP_Digest(data, len, out, &out_len, EVP_sha256(), nullptr) != 1) {
        std::fprintf(stderr, "error: SHA-256 failed\n");
        std::exit(1);
    }
}

// table[i] = first 8 bytes of sha256(byte i), read as a big-endian integer.
// Same derivation as _make_gear_table() in chunking.py.
std::array<uint64_t, 256> make_gear_table() {
    std::array<uint64_t, 256> table{};
    for (int i = 0; i < 256; i++) {
        uint8_t byte = static_cast<uint8_t>(i);
        uint8_t digest[SHA256_LEN];
        sha256(&byte, 1, digest);
        uint64_t value = 0;
        for (int j = 0; j < 8; j++) value = (value << 8) | digest[j];
        table[i] = value;
    }
    return table;
}

struct Params {
    size_t min_size, avg_size, max_size;
    uint64_t threshold;  // cut when h < threshold
};

// Returns the end position of the chunk that starts at `start`.
// Mirrors GearChunker.find_cut().
size_t find_cut(const uint8_t* data, size_t start, size_t end, const Params& p,
                const std::array<uint64_t, 256>& gear) {
    size_t limit = (end - start > p.max_size) ? start + p.max_size : end;
    size_t pos = start + p.min_size;
    if (pos >= limit) return limit;
    uint64_t h = 0;
    while (pos < limit) {
        // uint64_t arithmetic wraps around at 2^64 automatically, which is
        // what the "& MASK64" does in Python.
        h = (h << 1) + gear[data[pos]];
        pos++;
        if (h < p.threshold) return pos;
    }
    return limit;
}

bool parse_size(const char* s, size_t* out) {
    char* end = nullptr;
    errno = 0;
    unsigned long long v = std::strtoull(s, &end, 10);
    if (errno != 0 || end == s || *end != '\0' || s[0] == '-') return false;
    *out = static_cast<size_t>(v);
    return true;
}

}  // namespace

int main(int argc, char** argv) {
    Params p{};
    if (argc != 5 || !parse_size(argv[2], &p.min_size) || !parse_size(argv[3], &p.avg_size) ||
        !parse_size(argv[4], &p.max_size)) {
        std::fprintf(stderr, "usage: %s <file> <min_size> <avg_size> <max_size>\n", argv[0]);
        return 2;
    }
    // avg must be at least min + 2: with min + 1 the threshold would be 2^64,
    // which doesn't fit in 64 bits.
    if (!(0 < p.min_size && p.min_size < p.avg_size && p.avg_size - p.min_size >= 2 &&
          p.avg_size <= p.max_size)) {
        std::fprintf(stderr, "error: need 0 < min_size, min_size + 2 <= avg_size <= max_size\n");
        return 2;
    }
    // Python: threshold = 2**64 // (avg - min). 2^64 doesn't fit in 64 bits,
    // so do this one division with a 128-bit integer.
    uint64_t divisor = p.avg_size - p.min_size;
    p.threshold = static_cast<uint64_t>(((unsigned __int128)1 << 64) / divisor);

    int fd = open(argv[1], O_RDONLY);
    if (fd < 0) {
        std::fprintf(stderr, "error: cannot open %s: %s\n", argv[1], std::strerror(errno));
        return 1;
    }
    struct stat st{};
    if (fstat(fd, &st) != 0) {
        std::fprintf(stderr, "error: cannot stat %s: %s\n", argv[1], std::strerror(errno));
        return 1;
    }
    size_t size = static_cast<size_t>(st.st_size);
    if (size == 0) return 0;  // empty file: no chunks (and mmap can't map 0 bytes)

    // Map the file into memory: the OS loads pages as we read them.
    void* mapped = mmap(nullptr, size, PROT_READ, MAP_PRIVATE, fd, 0);
    if (mapped == MAP_FAILED) {
        std::fprintf(stderr, "error: cannot mmap %s: %s\n", argv[1], std::strerror(errno));
        return 1;
    }
    close(fd);
    const uint8_t* data = static_cast<const uint8_t*>(mapped);

    const auto gear = make_gear_table();
    static const char HEX[] = "0123456789abcdef";
    std::string out;  // collect all output, write it once at the end
    size_t start = 0;
    while (start < size) {
        size_t end = find_cut(data, start, size, p, gear);
        uint8_t digest[SHA256_LEN];
        sha256(data + start, end - start, digest);

        out += std::to_string(start);
        out += ' ';
        out += std::to_string(end - start);
        out += ' ';
        for (uint8_t b : digest) {
            out += HEX[b >> 4];
            out += HEX[b & 0xF];
        }
        out += '\n';
        start = end;
    }
    munmap(mapped, size);

    if (std::fwrite(out.data(), 1, out.size(), stdout) != out.size()) return 1;
    return 0;
}
