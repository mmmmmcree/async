include("${lib_root}/cmake/utilities/dependencies/deps_manifest.cmake")
lcf_fetch_deps_manifest("${CMAKE_CURRENT_LIST_DIR}/deps.json")

set(benchmark_target ${lib_target}_benchmark)
set(benchmark_results "${CMAKE_CURRENT_BINARY_DIR}/results/$<CONFIG>")

add_executable(${benchmark_target} EXCLUDE_FROM_ALL benchmark.cpp)
lcf_test_target(${benchmark_target} benchmark::benchmark)

# Performance runs are explicit, never part of the default build or CTest.
add_custom_target(${benchmark_target}_run
    COMMAND "${CMAKE_COMMAND}" -E make_directory "${benchmark_results}"
    COMMAND "$<TARGET_FILE:${benchmark_target}>"
        "--benchmark_out=${benchmark_results}/latest.json"
        --benchmark_out_format=json
    DEPENDS ${benchmark_target}
    WORKING_DIRECTORY "${CMAKE_CURRENT_SOURCE_DIR}"
    USES_TERMINAL VERBATIM)
