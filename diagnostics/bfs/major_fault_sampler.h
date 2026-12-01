#include <linux/perf_event.h>
#include <sys/ioctl.h>
#include <sys/syscall.h>
#include <unistd.h>
#include <cstring>
#include <cerrno>

// Use the address recorded by the software major-fault event for one in 127
// faults per BFS worker. Only this process is monitored.
struct MajorFaultSampler {
    static constexpr size_t ring_pages = 64;
    int fd = -1;
    void* mapping = MAP_FAILED;
    size_t bytes = 0;
    bool open_for_thread() {
        perf_event_attr attr{};
        attr.type = PERF_TYPE_SOFTWARE;
        attr.size = sizeof(attr);
        attr.config = PERF_COUNT_SW_PAGE_FAULTS_MAJ;
        attr.sample_period = 127;
        attr.sample_type = PERF_SAMPLE_ADDR;
        attr.disabled = 1;
        fd = syscall(SYS_perf_event_open, &attr, 0, -1, -1, PERF_FLAG_FD_CLOEXEC);
        if (fd < 0) return false;
        bytes = (ring_pages + 1) * static_cast<size_t>(sysconf(_SC_PAGESIZE));
        mapping = mmap(nullptr, bytes, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
        return mapping != MAP_FAILED;
    }
    void start() {
        if (ioctl(fd, PERF_EVENT_IOC_ENABLE, 0) != 0) throw std::runtime_error("perf enable failed");
    }
    void stop() {
        if (ioctl(fd, PERF_EVENT_IOC_DISABLE, 0) != 0) throw std::runtime_error("perf disable failed");
    }
    void dump(std::ostream& out, size_t worker) {
        const auto* meta = static_cast<const perf_event_mmap_page*>(mapping);
        const uint64_t head = __atomic_load_n(&meta->data_head, __ATOMIC_ACQUIRE);
        const auto* ring = static_cast<const char*>(mapping) + meta->data_offset;
        const uint64_t size = meta->data_size;
        if (!size || head > size) throw std::runtime_error("perf ring overrun");
        const auto copy = [&](uint64_t cursor, void* destination, size_t count) {
            const uint64_t offset = cursor % size;
            const size_t first = std::min<size_t>(count, size - offset);
            std::memcpy(destination, ring + offset, first);
            std::memcpy(static_cast<char*>(destination) + first, ring, count - first);
        };
        uint64_t lost = 0;
        for (uint64_t pos = 0; pos < head;) {
            perf_event_header header{};
            copy(pos, &header, sizeof(header));
            if (header.size < sizeof(header) || pos + header.size > head) throw std::runtime_error("invalid perf record");
            uint64_t val = 0;
            if (header.type == PERF_RECORD_SAMPLE) {
                copy(pos + sizeof(header), &val, sizeof(val));
                out << worker << ' ' << std::hex << val << std::dec << '\n';
            } else if (header.type == PERF_RECORD_LOST) {
                copy(pos + sizeof(header) + sizeof(uint64_t), &val, sizeof(val));
                lost += val;
            }
            pos += header.size;
        }
        if (lost) throw std::runtime_error("lost perf samples");
    }
    ~MajorFaultSampler() {
        if (mapping != MAP_FAILED) munmap(mapping, bytes);
        if (fd >= 0) ::close(fd);
    }
};

void copy_text(const fs::path& from, const fs::path& to) {
    std::ifstream in(from);
    std::ofstream out(to);
    if (!in || !out) throw std::runtime_error("snapshot open failed: " + from.string());
    out << in.rdbuf();
}
void capture(const fs::path& group, const std::string& prefix) {
    for (const auto* name : {"memory.stat", "memory.current", "memory.events", "io.stat", "cpu.stat"})
        copy_text(group / name, prefix + "." + name);
}
