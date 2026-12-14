cmake_minimum_required(VERSION 3.20)
project(crossroad LANGUAGES C)

set(CMAKE_C_STANDARD 17)
set(CMAKE_C_STANDARD_REQUIRED ON)
set(CMAKE_C_EXTENSIONS OFF)

option(ENABLE_SANITIZERS "ASan and UBSan" OFF)
add_compile_definitions(_POSIX_C_SOURCE=200809L)
if(CMAKE_C_COMPILER_ID MATCHES "GNU|Clang")
  add_compile_options(-Wall -Wextra -Wpedantic -Wconversion -Wshadow)
  if(ENABLE_SANITIZERS)
    add_compile_options(-fsanitize=address,undefined -fno-omit-frame-pointer
                        -fno-sanitize-recover=all)
    add_link_options(-fsanitize=address,undefined)
  endif()
elseif(ENABLE_SANITIZERS)
  message(FATAL_ERROR "ENABLE_SANITIZERS requires GCC or Clang")
endif()

add_library(crossroad STATIC src/config.c src/model.c src/io.c src/net.c src/protocol.c src/shutdown.c)
target_include_directories(crossroad PUBLIC src)

foreach(role server client observer)
  add_executable(crossroad_${role} src/${role}.c)
  target_link_libraries(crossroad_${role} PRIVATE crossroad)
endforeach()

add_executable(crossroad_ctl src/control.c)
target_link_libraries(crossroad_ctl PRIVATE crossroad)

include(CTest)
if(BUILD_TESTING)
  set(data_model "${CMAKE_CURRENT_SOURCE_DIR}/data/hand.conf")
  foreach(suite model protocol transport)
    add_executable(${suite}_test tests/test_${suite}.c)
    target_link_libraries(${suite}_test PRIVATE crossroad)
    add_test(NAME ${suite} COMMAND ${suite}_test ${data_${suite}})
    set_tests_properties(${suite} PROPERTIES TIMEOUT 10)
  endforeach()

  find_package(Python3 3.8 REQUIRED COMPONENTS Interpreter)
  foreach(suite scenarios requests boundaries observer observers control lifecycle)
    add_test(NAME ${suite} COMMAND ${Python3_EXECUTABLE} -B
      "${CMAKE_CURRENT_SOURCE_DIR}/tests/run.py" "${CMAKE_CURRENT_BINARY_DIR}" ${suite})
    set_tests_properties(${suite} PROPERTIES TIMEOUT 20)
  endforeach()
endif()
