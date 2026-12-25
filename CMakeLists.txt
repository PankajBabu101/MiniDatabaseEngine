cmake_minimum_required(VERSION 3.16)
project(mini_distributed_kv LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

option(ENABLE_TSAN "Build with ThreadSanitizer (-fsanitize=thread -g)" OFF)

add_library(kv_compile_options INTERFACE)
target_include_directories(kv_compile_options INTERFACE ${CMAKE_CURRENT_SOURCE_DIR}/include)
target_compile_options(kv_compile_options INTERFACE
    -Wall
    -Wextra
    -Wpedantic
    -pthread
)
target_link_options(kv_compile_options INTERFACE -pthread)

if(ENABLE_TSAN)
    target_compile_options(kv_compile_options INTERFACE
        -fsanitize=thread
        -g
        -O1
        -fno-omit-frame-pointer
    )
    target_link_options(kv_compile_options INTERFACE
        -fsanitize=thread
        -g
    )
endif()

add_executable(kv_node src/node.cpp)
target_link_libraries(kv_node PRIVATE kv_compile_options)

add_executable(coordinator src/coordinator.cpp)
target_link_libraries(coordinator PRIVATE kv_compile_options)

enable_testing()

add_executable(test_milestone_a tests/test_milestone_a.cpp)
target_link_libraries(test_milestone_a PRIVATE kv_compile_options)
add_test(NAME milestone_a_unit COMMAND test_milestone_a)

add_executable(test_milestone_b tests/test_milestone_b.cpp)
target_link_libraries(test_milestone_b PRIVATE kv_compile_options)
add_test(NAME milestone_b_unit COMMAND test_milestone_b)

add_executable(test_milestone_c tests/test_milestone_c.cpp)
target_link_libraries(test_milestone_c PRIVATE kv_compile_options)
add_test(NAME milestone_c_unit COMMAND test_milestone_c)
