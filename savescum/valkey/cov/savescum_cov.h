#ifndef SAVESCUM_COV_H
#define SAVESCUM_COV_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

#define SAVESCUM_COV_TOTAL_BYTES 262144U
#define SAVESCUM_COV_HEADER_BYTES 4096U
#define SAVESCUM_COV_DEFAULT_OFFSET 4096U
#define SAVESCUM_COV_DEFAULT_SIZE 65536U

int savescum_cov_init(void);
int savescum_cov_is_mapped(void);
uint8_t *savescum_cov_slot_ptr(void);
uint32_t savescum_cov_slot_size(void);
uint32_t savescum_cov_guard_count(void);
void savescum_cov_hit(uint32_t edge_id);
void savescum_cov_clear_slot(void);

void __sanitizer_cov_trace_pc_guard_init(uint32_t *start, uint32_t *stop);
void __sanitizer_cov_trace_pc_guard(uint32_t *guard);

#ifdef __cplusplus
}
#endif

#endif
