cmake_minimum_required(VERSION 3.12)
project(UMQ)

# CMake 4 refuses dependencies that declare an older minimum than 3.5 (the
# pinned googletest does); without this a fresh configure fails outright.
set(CMAKE_POLICY_VERSION_MINIMUM 3.5)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

# Default to an optimised build: a broker built without CMAKE_BUILD_TYPE
# would otherwise compile at -O0 and run an order of magnitude slower.
# An explicit -DCMAKE_BUILD_TYPE=... still wins.
if(NOT CMAKE_BUILD_TYPE AND NOT CMAKE_CONFIGURATION_TYPES)
    set(CMAKE_BUILD_TYPE Release CACHE STRING
        "Build type (Release, Debug, RelWithDebInfo, MinSizeRel)" FORCE)
endif()

# The broker parses untrusted wire input; treat the default warning set as
# part of the build (cleaned and kept clean). -Wno-unused-parameter: a long
# tail of protocol handlers takes parameters some editions ignore.
if(CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang")
    add_compile_options(-Wall -Wextra -Wno-unused-parameter)
endif()

# Optional instrumentation build: -DUMQ_SANITIZE=thread|address|undefined
# compiles the whole tree (library + tests) with the matching sanitizer.
# ThreadSanitizer wants the symbols for precise reports; AddressSanitizer and
# UBSan get them too since the cost only matters at -O0.
set(UMQ_SANITIZE "" CACHE STRING "Build with sanitizer (thread, address, undefined)")
if(UMQ_SANITIZE)
    if(CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang")
        add_compile_options(-g -fno-omit-frame-pointer "-fsanitize=${UMQ_SANITIZE}")
        add_link_options("-fsanitize=${UMQ_SANITIZE}")
    else()
        message(FATAL_ERROR "UMQ_SANITIZE is only supported with GCC/Clang")
    endif()
endif()


# Create a library target for UMQ
add_library(umq_lib STATIC
    src/MQTT.cpp
    src/Frame.cpp
    src/Trie.cpp
    src/Topic.cpp
    src/Message.cpp
    src/SysTopics.cpp
    src/Broker.cpp
    src/Server.cpp
    src/Listener.cpp
    src/Connection.cpp
    src/Session.cpp
    src/Auth.cpp
    src/Store.cpp
    src/TLS.cpp
    src/WebSocket.cpp
    src/MQTTSN.cpp
    src/AMQPWire.cpp
    src/AMQPBroker.cpp
    src/AMQPConnection.cpp
    src/AMQPStore.cpp
    src/KafkaWire.cpp
    src/KafkaBroker.cpp
    src/KafkaLog.cpp
    src/KafkaProtocol.cpp
    src/KafkaCodec.cpp
    src/KafkaConnection.cpp
    src/Scram.cpp
    src/KafkaServer.cpp
    src/KafkaReactor.cpp
    src/KafkaConnect.cpp
)

add_executable(umq_kafka src/KafkaMain.cpp)
target_link_libraries(umq_kafka PRIVATE umq_lib pthread)

# MQTT over QUIC (opt-in). Built only when libmsquic is available; without it
# the broker compiles and runs exactly as before, minus the UMQ_QUIC_PORT
# listener.
find_library(MSQUIC_LIBRARY msquic)
if(MSQUIC_LIBRARY)
    message(STATUS "libmsquic found: ${MSQUIC_LIBRARY} - MQTT over QUIC enabled")
    target_sources(umq_lib PRIVATE src/QUIC.cpp)
    target_compile_definitions(umq_lib PUBLIC UMQ_WITH_QUIC)
    target_link_libraries(umq_lib PUBLIC ${MSQUIC_LIBRARY})
else()
    message(STATUS "libmsquic not found - MQTT over QUIC disabled")
endif()

# Set include directories for the library
target_include_directories(umq_lib PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/src)

# TLS is required: the broker speaks plaintext when no certificate is configured
find_package(OpenSSL REQUIRED)
target_link_libraries(umq_lib PUBLIC OpenSSL::SSL OpenSSL::Crypto)

# zlib: inflates gzip-compressed Kafka record batches. Optional so the broker
# still builds (minus gzip produce/fetch support) on systems without it.
find_package(ZLIB)
if(ZLIB_FOUND)
    target_compile_definitions(umq_lib PUBLIC UMQ_WITH_ZLIB)
    target_link_libraries(umq_lib PUBLIC ZLIB::ZLIB)
    message(STATUS "zlib found: Kafka gzip compression enabled")
else()
    message(STATUS "zlib not found - Kafka gzip-compressed batches are refused")
endif()

# zstd: the only Kafka codec whose decoder is not written by hand here (the
# FSE/Huffman entropy stage is far too much machinery to reimplement). Optional
# in the same way as zlib: without it zstd batches are refused with
# UNKNOWN_COMPRESSION_TYPE, everything else keeps working.
find_path(ZSTD_INCLUDE_DIR zstd.h)
find_library(ZSTD_LIBRARY zstd)
if(ZSTD_INCLUDE_DIR AND ZSTD_LIBRARY)
    target_include_directories(umq_lib PUBLIC ${ZSTD_INCLUDE_DIR})
    target_compile_definitions(umq_lib PUBLIC UMQ_WITH_ZSTD)
    target_link_libraries(umq_lib PUBLIC ${ZSTD_LIBRARY})
    message(STATUS "libzstd found: Kafka zstd compression enabled")
else()
    message(STATUS "libzstd not found - Kafka zstd-compressed batches are refused")
endif()

# Create executable
add_executable(umq 
    src/Main.cpp 
)

# Include directories
target_include_directories(umq PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)

# Link against necessary libraries (e.g., pthread for threading)
target_link_libraries(umq PRIVATE pthread)

# Link the main executable with the library
target_link_libraries(umq PRIVATE umq_lib)


# Add Google Test
include(FetchContent)
FetchContent_Declare(
  googletest
  URL https://github.com/google/googletest/archive/609281088cfefc76f9d0ce82e1ff6c30cc3591e5.zip
  URL_HASH SHA256=5cf189eb6847b4f8fc603a3ffff3b0771c08eec7dd4bd961bfd45477dd13eb73
)
FetchContent_MakeAvailable(googletest)

# Enable testing
enable_testing()

# Add the test directory
add_subdirectory(tests)
