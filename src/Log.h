#ifndef FLOWMQ_LOG_H
#define FLOWMQ_LOG_H
#pragma once

#include <cstdarg>
#include <cstdio>
#include <cstdlib>

//! Every logger is printf-style variadic; the format attribute makes the
//! compiler catch mismatched format strings at the call sites instead of
//! letting them read garbage at runtime.
#if defined(__GNUC__) || defined(__clang__)
#define FLOWMQ_PRINTF_FORMAT(stringIndex, firstArg) \
    __attribute__((format(printf, stringIndex, firstArg)))
#else
#define FLOWMQ_PRINTF_FORMAT(stringIndex, firstArg)
#endif

namespace MQTT {

/*!
 * Minimal logging helper.
 *
 * Debug traces are only emitted when the FLOWMQ_DEBUG environment variable is
 * set (to anything), so that a normal run keeps stdout/stderr clean while the
 * traces remain available when diagnosing a problem.
 */
inline bool debugEnabled() {
    static const bool enabled = std::getenv("FLOWMQ_DEBUG") != nullptr;
    return enabled;
}

inline void logDebugV(const char *format, va_list args) FLOWMQ_PRINTF_FORMAT(1, 0);
inline void logDebugV(const char *format, va_list args) {
    std::fputs("[flowmq] ", stderr);
    std::vfprintf(stderr, format, args);
    std::fputc('\n', stderr);
}

inline void logDebug(const char *format, ...) FLOWMQ_PRINTF_FORMAT(1, 2);
inline void logDebug(const char *format, ...) {
    if (!debugEnabled()) {
        return;
    }
    va_list args;
    va_start(args, format);
    logDebugV(format, args);
    va_end(args);
}

inline void logInfo(const char *format, ...) FLOWMQ_PRINTF_FORMAT(1, 2);
inline void logInfo(const char *format, ...) {
    va_list args;
    va_start(args, format);
    std::vfprintf(stdout, format, args);
    std::fputc('\n', stdout);
    va_end(args);
}

inline void logError(const char *format, ...) FLOWMQ_PRINTF_FORMAT(1, 2);
inline void logError(const char *format, ...) {
    va_list args;
    va_start(args, format);
    std::fputs("[flowmq] error: ", stderr);
    std::vfprintf(stderr, format, args);
    std::fputc('\n', stderr);
    va_end(args);
}

//! Non-fatal anomaly worth surfacing: the operation succeeded, but the broker
//! had to paper over something a client got wrong.
inline void logWarn(const char *format, ...) FLOWMQ_PRINTF_FORMAT(1, 2);
inline void logWarn(const char *format, ...) {
    va_list args;
    va_start(args, format);
    std::fputs("[flowmq] warn: ", stderr);
    std::vfprintf(stderr, format, args);
    std::fputc('\n', stderr);
    va_end(args);
}

} // namespace MQTT

#endif
