#include "savescum_cov.h"

#include <fcntl.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <unistd.h>

#if defined(__clang__)
#define SAVESCUM_NO_COV __attribute__((no_sanitize("coverage")))
#else
#define SAVESCUM_NO_COV
#endif

#define COV_ABI_VERSION 1U
#define COV_GLOBAL_HEADER_SIZE 64U
#define COV_SLOT_DESC_SIZE 64U
#define COV_MAX_SLOTS 15U
#define COV_SERVICE_NAME_BYTES 32U
#define COV_SLOT_FLAG_ACTIVE 1U
#define COV_GUARD_INITIALIZED_BIT 0x80000000U

static uint8_t g_fallback_slot[SAVESCUM_COV_DEFAULT_SIZE];
static uint8_t *g_cov_slot = g_fallback_slot;
static uint32_t g_cov_size = SAVESCUM_COV_DEFAULT_SIZE;
static uint32_t g_cov_mask = SAVESCUM_COV_DEFAULT_SIZE - 1U;
static int g_cov_initialized = 0;
static int g_cov_mapped = 0;
static uint32_t g_guard_seq = 0;

SAVESCUM_NO_COV static inline void write_u16_le(uint8_t *dst, uint16_t val) {
  dst[0] = (uint8_t)(val & 0xffU);
  dst[1] = (uint8_t)((val >> 8) & 0xffU);
}

SAVESCUM_NO_COV static inline void write_u32_le(uint8_t *dst, uint32_t val) {
  dst[0] = (uint8_t)(val & 0xffU);
  dst[1] = (uint8_t)((val >> 8) & 0xffU);
  dst[2] = (uint8_t)((val >> 16) & 0xffU);
  dst[3] = (uint8_t)((val >> 24) & 0xffU);
}

SAVESCUM_NO_COV static inline uint32_t read_u32_le(const uint8_t *src) {
  return (uint32_t)src[0] | ((uint32_t)src[1] << 8) | ((uint32_t)src[2] << 16) |
         ((uint32_t)src[3] << 24);
}

SAVESCUM_NO_COV static uint32_t fnv1a_32(const char *s) {
  uint32_t hash = 0x811c9dc5U;
  while (*s != '\0') {
    hash ^= (uint32_t)(uint8_t)(*s++);
    hash *= 0x01000193U;
  }
  return hash;
}

SAVESCUM_NO_COV static uint32_t mix_guard_id(uint32_t seq) {
  uint32_t h = seq;
  h ^= h >> 16;
  h *= 0x7feb352dU;
  h ^= h >> 15;
  h *= 0x846ca68bU;
  h ^= h >> 16;
  return h;
}

SAVESCUM_NO_COV static int is_valid_slot_range(uint32_t offset, uint32_t size) {
  if (offset < SAVESCUM_COV_HEADER_BYTES || (offset % SAVESCUM_COV_HEADER_BYTES) != 0U) {
    return 0;
  }
  if (size < SAVESCUM_COV_HEADER_BYTES || size > SAVESCUM_COV_DEFAULT_SIZE) {
    return 0;
  }
  if ((size & (size - 1U)) != 0U) {
    return 0;
  }
  if (offset > SAVESCUM_COV_TOTAL_BYTES || size > SAVESCUM_COV_TOTAL_BYTES - offset) {
    return 0;
  }
  return 1;
}

SAVESCUM_NO_COV static int parse_u32_env(const char *name, uint32_t *out) {
  const char *raw = getenv(name);
  if (raw == NULL || raw[0] == '\0') {
    return 0;
  }
  uint64_t acc = 0;
  for (const char *p = raw; *p != '\0'; p++) {
    if (*p < '0' || *p > '9') {
      return 0;
    }
    acc = acc * 10ULL + (uint64_t)(*p - '0');
    if (acc > 0xffffffffULL) {
      return 0;
    }
  }
  *out = (uint32_t)acc;
  return 1;
}

SAVESCUM_NO_COV static void init_standalone_header(uint8_t *base, const char *service_name) {
  memset(base, 0, SAVESCUM_COV_HEADER_BYTES);
  memcpy(base, "SVSCOV01", 8);
  write_u32_le(base + 8, COV_ABI_VERSION);
  write_u32_le(base + 12, SAVESCUM_COV_TOTAL_BYTES);
  write_u32_le(base + 16, 1U);

  uint8_t *slot = base + COV_GLOBAL_HEADER_SIZE;
  write_u16_le(slot + 0, 0U);
  write_u16_le(slot + 2, COV_SLOT_FLAG_ACTIVE);
  write_u32_le(slot + 4, fnv1a_32(service_name));
  write_u32_le(slot + 8, SAVESCUM_COV_DEFAULT_OFFSET);
  write_u32_le(slot + 12, SAVESCUM_COV_DEFAULT_SIZE);
  size_t len = strlen(service_name);
  if (len > COV_SERVICE_NAME_BYTES) {
    len = COV_SERVICE_NAME_BYTES;
    while (len > 0U && (((unsigned char)service_name[len]) & 0xC0U) == 0x80U) {
      len--;
    }
  }
  memcpy(slot + 16, service_name, len);
}

SAVESCUM_NO_COV int savescum_cov_init(void) {
  if (g_cov_mapped) {
    return 1;
  }
  g_cov_initialized = 1;

  const char *path = getenv("SAVESCUM_COV_PATH");
  if (path == NULL || path[0] == '\0') {
    path = "/dev/savescum-cov";
  }

  int fd = open(path, O_RDWR | O_CLOEXEC);
  if (fd < 0) {
    return 0;
  }

  uint32_t env_offset = 0;
  uint32_t env_size = 0;
  int has_offset = parse_u32_env("SAVESCUM_COV_OFFSET", &env_offset);
  int has_size = parse_u32_env("SAVESCUM_COV_SIZE", &env_size);

  if (has_offset && has_size && is_valid_slot_range(env_offset, env_size)) {
    void *mapped = mmap(NULL, env_size, PROT_READ | PROT_WRITE, MAP_SHARED, fd, (off_t)env_offset);
    close(fd);
    if (mapped == MAP_FAILED) {
      return 0;
    }
    g_cov_slot = (uint8_t *)mapped;
    g_cov_size = env_size;
    g_cov_mask = env_size - 1U;
    g_cov_mapped = 1;
    return 1;
  }

  void *mapped =
      mmap(NULL, SAVESCUM_COV_TOTAL_BYTES, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
  close(fd);
  if (mapped == MAP_FAILED) {
    return 0;
  }

  uint8_t *base = (uint8_t *)mapped;
  uint32_t slot_offset = SAVESCUM_COV_DEFAULT_OFFSET;
  uint32_t slot_size = SAVESCUM_COV_DEFAULT_SIZE;

  static const uint8_t zero_magic[8] = {0, 0, 0, 0, 0, 0, 0, 0};
  if (memcmp(base, zero_magic, 8) == 0) {
    const char *service = getenv("SAVESCUM_COV_SERVICE");
    if (service == NULL || service[0] == '\0') {
      service = "default";
    }
    init_standalone_header(base, service);
  } else if (memcmp(base, "SVSCOV01", 8) == 0) {
    uint32_t slot_count = read_u32_le(base + 16);
    uint32_t wanted_slot = 0;
    (void)parse_u32_env("SAVESCUM_COV_SLOT", &wanted_slot);
    if (slot_count > 0U && slot_count <= COV_MAX_SLOTS) {
      if (wanted_slot >= slot_count) {
        wanted_slot = 0U;
      }
      const uint8_t *desc = base + COV_GLOBAL_HEADER_SIZE + wanted_slot * COV_SLOT_DESC_SIZE;
      uint32_t off = read_u32_le(desc + 8);
      uint32_t len = read_u32_le(desc + 12);
      if (is_valid_slot_range(off, len)) {
        slot_offset = off;
        slot_size = len;
      }
    }
  } else {
    munmap(mapped, SAVESCUM_COV_TOTAL_BYTES);
    return 0;
  }

  g_cov_slot = base + slot_offset;
  g_cov_size = slot_size;
  g_cov_mask = slot_size - 1U;
  g_cov_mapped = 1;
  return 1;
}

SAVESCUM_NO_COV int savescum_cov_is_mapped(void) { return g_cov_mapped; }

SAVESCUM_NO_COV uint8_t *savescum_cov_slot_ptr(void) { return g_cov_slot; }

SAVESCUM_NO_COV uint32_t savescum_cov_slot_size(void) { return g_cov_size; }

SAVESCUM_NO_COV uint32_t savescum_cov_guard_count(void) { return g_guard_seq; }

SAVESCUM_NO_COV void savescum_cov_hit(uint32_t edge_id) {
  uint8_t *cell = g_cov_slot + (edge_id & g_cov_mask);
  uint8_t c = *cell;
  *cell = (uint8_t)(c + (uint8_t)(c != 255U));
}

SAVESCUM_NO_COV void savescum_cov_clear_slot(void) {
  if (g_cov_mapped) {
    memset(g_cov_slot, 0, g_cov_size);
  }
}

SAVESCUM_NO_COV __attribute__((constructor)) static void savescum_cov_ctor(void) {
  if (!g_cov_initialized) {
    (void)savescum_cov_init();
  }
}

SAVESCUM_NO_COV void __sanitizer_cov_trace_pc_guard_init(uint32_t *start, uint32_t *stop) {
  if (!g_cov_initialized) {
    (void)savescum_cov_init();
  }
  if (start == stop || *start != 0U) {
    return;
  }
  for (uint32_t *guard = start; guard < stop; guard++) {
    uint32_t seq = ++g_guard_seq;
    *guard = (mix_guard_id(seq) & 0x7fffffffU) | COV_GUARD_INITIALIZED_BIT;
  }
}

SAVESCUM_NO_COV void __sanitizer_cov_trace_pc_guard(uint32_t *guard) {
  uint32_t idx = *guard & g_cov_mask;
  uint8_t *cell = g_cov_slot + idx;
  uint8_t c = *cell;
  *cell = (uint8_t)(c + (uint8_t)(c != 255U));
}
