cmake_minimum_required(VERSION 3.12)
project(FlowMQ)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)


# Create a library target for FlowMQ
add_library(flowmq_lib STATIC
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
    src/KafkaConnection.cpp
    src/KafkaServer.cpp
    src/KafkaConnect.cpp
)

add_executable(flowmq_kafka src/KafkaMain.cpp)
target_link_libraries(flowmq_kafka PRIVATE flowmq_lib pthread)

# MQTT over QUIC (opt-in). Built only when libmsquic is available; without it
# the broker compiles and runs exactly as before, minus the FLOWMQ_QUIC_PORT
# listener.
find_library(MSQUIC_LIBRARY msquic)
if(MSQUIC_LIBRARY)
    message(STATUS "libmsquic found: ${MSQUIC_LIBRARY} - MQTT over QUIC enabled")
    target_sources(flowmq_lib PRIVATE src/QUIC.cpp)
    target_compile_definitions(flowmq_lib PUBLIC FLOWMQ_WITH_QUIC)
    target_link_libraries(flowmq_lib PUBLIC ${MSQUIC_LIBRARY})
else()
    message(STATUS "libmsquic not found - MQTT over QUIC disabled")
endif()

# Set include directories for the library
target_include_directories(flowmq_lib PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/src)

# TLS is required: the broker speaks plaintext when no certificate is configured
find_package(OpenSSL REQUIRED)
target_link_libraries(flowmq_lib PUBLIC OpenSSL::SSL OpenSSL::Crypto)

# zlib is used to decompress gzip record batches
find_package(ZLIB REQUIRED)
target_link_libraries(flowmq_lib PUBLIC ZLIB::ZLIB)

# Create executable
add_executable(flowmq 
    src/Main.cpp 
)

# Include directories
target_include_directories(flowmq PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)

# Link against necessary libraries (e.g., pthread for threading)
target_link_libraries(flowmq PRIVATE pthread)

# Link the main executable with the library
target_link_libraries(flowmq PRIVATE flowmq_lib)


# Add Google Test
include(FetchContent)
FetchContent_Declare(
  googletest
  URL https://github.com/google/googletest/archive/609281088cfefc76f9d0ce82e1ff6c30cc3591e5.zip
)
FetchContent_MakeAvailable(googletest)

# Enable testing
enable_testing()

# Add the test directory
add_subdirectory(tests)
