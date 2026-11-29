/*
 * SPDX-License-Identifier: BSD-2-Clause
 *
 * Copyright 2026, Tarantool AUTHORS, please see AUTHORS file.
 */
#pragma once

#include "ann_backend.h"

#if defined(__cplusplus)
extern "C" {
#endif

/** Convert a finite number to float32 with ties-to-even rounding. */
enum ann_status
ann_f32_from_double(double value, float *out);

/** Canonicalize an input vector, then validate its selected metric. */
enum ann_status
ann_vector_from_double(const double *input, uint32_t dimension,
		       enum ann_metric metric, float *out);

/** Validate an already canonical float32 vector. */
enum ann_status
ann_vector_validate_f32(const float *vector, uint32_t dimension,
			enum ann_metric metric);

/** Validate a query while charging components to the operation budget. */
enum ann_status
ann_query_validate(const float *query, uint32_t dimension,
		   enum ann_metric metric, struct ann_search_control *control);

/** Validate a packed little-endian vector without allocating or copying. */
enum ann_status
ann_vector_validate_le(const void *data, uint32_t dimension,
		       enum ann_metric metric);

/** Distance between native or packed little-endian coordinate arrays. */
enum ann_status
ann_distance_raw(const void *query, bool query_le, const void *vector,
		 bool vector_le, uint32_t dimension, enum ann_metric metric,
		 struct ann_search_control *control, double *out);

/** Native float32 and packed coordinates have the same byte order. */
#if defined(__BYTE_ORDER__) && __BYTE_ORDER__ == __ORDER_LITTLE_ENDIAN__
#define ANN_COORDINATES_NATIVE_LE 1
#else
#define ANN_COORDINATES_NATIVE_LE 0
#endif

/** Squared L2 distance for previously validated coordinates. */
enum ann_status
ann_distance_l2_validated(const void *query, bool query_le,
			  const void *vector, bool vector_le,
			  uint32_t dimension,
			  struct ann_search_control *control, double *out);

/** Cosine distance for coordinates already validated for that metric. */
enum ann_status
ann_distance_cosine_validated(const void *query, bool query_le,
			      const void *vector, bool vector_le,
			      uint32_t dimension,
			      struct ann_search_control *control, double *out);

/** Compute f32_f64_v1 distance, consuming shared control when given. */
enum ann_status
ann_distance(const float *query, const float *vector, uint32_t dimension,
	     enum ann_metric metric, struct ann_search_control *control,
	     double *out);

#if defined(__cplusplus)
} /* extern "C" */
#endif
