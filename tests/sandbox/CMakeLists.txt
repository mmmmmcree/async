set(sandbox_target ${lib_target}_sandbox)
set(sandbox_test ${lib_target}.sandbox)

add_executable(${sandbox_target} sandbox.cpp)
lcf_test_target(${sandbox_target})

add_test(NAME ${sandbox_test}
    COMMAND ${sandbox_target}
    WORKING_DIRECTORY "${CMAKE_CURRENT_SOURCE_DIR}")
set_tests_properties(${sandbox_test} PROPERTIES LABELS sandbox TIMEOUT 15)

add_executable(${sandbox_target}_services services_sandbox.cpp)
lcf_test_target(${sandbox_target}_services)
add_test(NAME ${sandbox_test}.services COMMAND ${sandbox_target}_services 0)
add_test(NAME ${sandbox_test}.services.worker COMMAND ${sandbox_target}_services 1)
set_tests_properties(${sandbox_test}.services ${sandbox_test}.services.worker PROPERTIES LABELS sandbox TIMEOUT 15)

add_test(NAME ${sandbox_test}.services.unpaced COMMAND ${sandbox_target}_services 2 --unpaced)
set_tests_properties(${sandbox_test}.services.unpaced PROPERTIES LABELS sandbox TIMEOUT 15)
