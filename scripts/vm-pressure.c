#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <sys/mman.h>
#include <time.h>

enum { mib = 1024 * 1024, bytes = 60 * mib };

static unsigned long swap_usage(void)
{
    FILE *file = fopen("/sys/fs/cgroup/pressure/memory.swap.current", "r");
    unsigned long used = 0;
    if (file == NULL || fscanf(file, "%lu", &used) != 1)
        exit(2);
    fclose(file);
    return used;
}

static uint64_t now_ns(void)
{
    struct timespec ts;
    if (clock_gettime(CLOCK_MONOTONIC, &ts) != 0)
        exit(2);
    return (uint64_t)ts.tv_sec * UINT64_C(1000000000) + (uint64_t)ts.tv_nsec;
}

int main(void)
{
    volatile uint64_t *memory = mmap(NULL, bytes, PROT_READ | PROT_WRITE,
                                     MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
    if (memory == MAP_FAILED) {
        perror("mmap");
        return 1;
    }
    uint64_t start = now_ns();
    for (size_t index = 0; index < bytes / sizeof(*memory); index++)
        memory[index] = (uint64_t)index * UINT64_C(0x9e3779b97f4a7c15);

    uint64_t populated = now_ns();
    unsigned long peak = swap_usage();
    for (size_t index = bytes / sizeof(*memory); index-- > 0;)
        if (memory[index] != (uint64_t)index * UINT64_C(0x9e3779b97f4a7c15)) {
            fprintf(stderr, "corrupt word at %zu\n", index);
            return 3;
        }
    uint64_t verified = now_ns();
    unsigned long after = swap_usage();
    if (after > peak)
        peak = after;
    printf("PRESSURE checked_bytes=%d swap_bytes=%lu populate_ms=%.3f verify_ms=%.3f\n",
           bytes, peak, (populated - start) / 1e6, (verified - populated) / 1e6);
    return peak == 0;
}
