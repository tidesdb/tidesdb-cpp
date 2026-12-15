cmake_minimum_required(VERSION 3.16)
project(tidesdb_cpp VERSION 2.5.3 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

option(TIDESDB_CPP_BUILD_TESTS "Build tests" ON)

# Platform-specific compiler flags
if(MSVC)
    add_compile_options(/W4)
elseif(MINGW)
    add_compile_options(-Wall -Wextra)
else()
    add_compile_options(-Wall -Wextra -Wpedantic -fpermissive)
endif()

option(TIDESDB_CPP_WITH_SANITIZER "Build with address and undefined behaviour sanitizers" OFF)
if(TIDESDB_CPP_WITH_SANITIZER AND NOT MSVC)
    add_compile_options(-fsanitize=address,undefined -fno-omit-frame-pointer)
    add_link_options(-fsanitize=address,undefined)
endif()

# Point CMAKE_PREFIX_PATH (or TIDESDB_INCLUDE_DIR and TIDESDB_LIBRARY) at a TidesDB 10
# install; its prefix is searched before the system directories.
find_path(TIDESDB_INCLUDE_DIR NAMES tidesdb/db.h)
if(NOT TIDESDB_INCLUDE_DIR)
    message(FATAL_ERROR "tidesdb/db.h not found; set CMAKE_PREFIX_PATH to a TidesDB install")
endif()
find_library(TIDESDB_LIBRARY NAMES tidesdb REQUIRED)

if(WIN32)
    find_package(zstd CONFIG REQUIRED)
    find_package(Snappy CONFIG REQUIRED)
    find_package(lz4 CONFIG REQUIRED)
    find_package(PThreads4W REQUIRED)
endif()

# Create the library
add_library(tidesdb_cpp STATIC src/tidesdb.cpp)
add_library(tidesdb::cpp ALIAS tidesdb_cpp)

target_include_directories(tidesdb_cpp
    PUBLIC
        $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
        $<INSTALL_INTERFACE:include>
)
target_include_directories(tidesdb_cpp PUBLIC ${TIDESDB_INCLUDE_DIR})

# Platform-specific include/link directories and libraries
if(APPLE)
    if(CMAKE_SYSTEM_PROCESSOR STREQUAL "arm64")
        target_include_directories(tidesdb_cpp PUBLIC /opt/homebrew/include)
        target_link_directories(tidesdb_cpp PUBLIC /opt/homebrew/lib)
    else()
        target_include_directories(tidesdb_cpp PUBLIC /usr/local/include)
        target_link_directories(tidesdb_cpp PUBLIC /usr/local/lib)
    endif()
    target_link_libraries(tidesdb_cpp PUBLIC ${TIDESDB_LIBRARY})
elseif(WIN32)
    if(MINGW)
        target_include_directories(tidesdb_cpp PUBLIC /mingw64/include)
        target_link_directories(tidesdb_cpp PUBLIC /mingw64/lib)
    endif()
    # TidesDB builds as a static library on Windows, so its compression libraries are linked
    # here too; any that TidesDB was built without are simply not found or not used.
    set(TIDESDB_DEPENDENCIES)
    foreach(dependency zstd lz4 snappy)
        find_library(TIDESDB_${dependency}_LIBRARY NAMES ${dependency})
        if(TIDESDB_${dependency}_LIBRARY)
            list(APPEND TIDESDB_DEPENDENCIES ${TIDESDB_${dependency}_LIBRARY})
        endif()
    endforeach()
    target_link_libraries(tidesdb_cpp PUBLIC ${TIDESDB_LIBRARY} ${TIDESDB_DEPENDENCIES})
    if(MINGW)
        target_link_libraries(tidesdb_cpp PUBLIC pthread)
    endif()
else()
    # Linux and other Unix
    target_link_libraries(tidesdb_cpp PUBLIC ${TIDESDB_LIBRARY})
endif()

# Installation
install(TARGETS tidesdb_cpp
    EXPORT tidesdb_cpp-targets
    LIBRARY DESTINATION lib
    ARCHIVE DESTINATION lib
    RUNTIME DESTINATION bin
)

install(DIRECTORY include/tidesdb DESTINATION include)

install(EXPORT tidesdb_cpp-targets
    FILE tidesdb_cpp-config.cmake
    NAMESPACE tidesdb::
    DESTINATION lib/cmake/tidesdb_cpp
)

# Tests
if(TIDESDB_CPP_BUILD_TESTS)
    include(FetchContent)
    FetchContent_Declare(
        googletest
        URL https://github.com/google/googletest/archive/refs/tags/v1.14.0.zip
    )
    set(gtest_force_shared_crt ON CACHE BOOL "" FORCE)
    FetchContent_MakeAvailable(googletest)

    enable_testing()
    add_executable(tidesdb_cpp_tests tests/tidesdb_test.cpp)
    target_link_libraries(tidesdb_cpp_tests PRIVATE GTest::gtest_main tidesdb_cpp)

    include(GoogleTest)
    gtest_discover_tests(tidesdb_cpp_tests)
endif()