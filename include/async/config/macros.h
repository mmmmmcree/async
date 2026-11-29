#pragma once

// The module interface overrides this locally after loading external headers.
#ifndef LCF_ASYNC_EXPORT
#define LCF_ASYNC_EXPORT
#endif

#ifndef LCF_ASYNC_NO_UNIQUE_ADDRESS
#if __has_cpp_attribute(msvc::no_unique_address)
#define LCF_ASYNC_NO_UNIQUE_ADDRESS [[msvc::no_unique_address]]
#elif __has_cpp_attribute(no_unique_address)
#define LCF_ASYNC_NO_UNIQUE_ADDRESS [[no_unique_address]]
#else
#define LCF_ASYNC_NO_UNIQUE_ADDRESS
#endif
#endif
