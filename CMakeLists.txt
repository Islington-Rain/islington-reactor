cmake_minimum_required(VERSION 3.14)
project(islington_reactor VERSION 1.0.0 LANGUAGES CXX)

if(NOT CMAKE_SYSTEM_NAME STREQUAL "Linux")
  message(WARNING "islington-reactor targets Linux (epoll/timerfd/eventfd); "
                  "building on ${CMAKE_SYSTEM_NAME} may fail.")
endif()

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

if(NOT CMAKE_BUILD_TYPE AND NOT CMAKE_CONFIGURATION_TYPES)
  set(CMAKE_BUILD_TYPE Release CACHE STRING "Build type" FORCE)
endif()

include(GNUInstallDirs)

option(REACTOR_BUILD_EXAMPLES "Build example servers" ON)
option(REACTOR_BUILD_BENCHMARKS "Build benchmark tools" ON)
option(REACTOR_BUILD_TESTS "Build unit tests" ON)

find_package(Threads REQUIRED)

add_library(reactor STATIC
  src/Acceptor.cpp
  src/Buffer.cpp
  src/Channel.cpp
  src/EpollPoller.cpp
  src/EventLoop.cpp
  src/EventLoopThread.cpp
  src/EventLoopThreadPool.cpp
  src/InetAddress.cpp
  src/PollPoller.cpp
  src/Poller.cpp
  src/Socket.cpp
  src/TcpConnection.cpp
  src/TcpServer.cpp
  src/TimerQueue.cpp
)
add_library(reactor::reactor ALIAS reactor)

target_include_directories(reactor PUBLIC
  $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
  $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>
)
target_link_libraries(reactor PUBLIC Threads::Threads)
target_compile_options(reactor PRIVATE -Wall -Wextra -Wpedantic)

if(REACTOR_BUILD_EXAMPLES)
  foreach(example echo_server http_server timer_server)
    add_executable(${example} examples/${example}.cpp)
    target_link_libraries(${example} PRIVATE reactor::reactor)
    target_compile_options(${example} PRIVATE -Wall -Wextra -Wpedantic)
  endforeach()
endif()

if(REACTOR_BUILD_BENCHMARKS)
  add_executable(echo_bench benchmarks/echo_bench.cpp)
  target_link_libraries(echo_bench PRIVATE Threads::Threads)
  target_compile_options(echo_bench PRIVATE -Wall -Wextra -Wpedantic)
endif()

if(REACTOR_BUILD_TESTS)
  enable_testing()
  foreach(test_name test_buffer test_eventloop)
    add_executable(${test_name} tests/${test_name}.cpp)
    target_link_libraries(${test_name} PRIVATE reactor::reactor)
    target_compile_options(${test_name} PRIVATE -Wall -Wextra -Wpedantic)
    add_test(NAME ${test_name} COMMAND ${test_name})
  endforeach()
endif()

# ---- install rules -----------------------------------------------------------
install(TARGETS reactor EXPORT reactorTargets
  ARCHIVE DESTINATION ${CMAKE_INSTALL_LIBDIR}
)
install(DIRECTORY include/reactor DESTINATION ${CMAKE_INSTALL_INCLUDEDIR})
install(EXPORT reactorTargets
  FILE reactorTargets.cmake
  NAMESPACE reactor::
  DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/reactor
)

include(CMakePackageConfigHelpers)
write_basic_package_version_file(
  "${CMAKE_CURRENT_BINARY_DIR}/reactorConfigVersion.cmake"
  VERSION ${PROJECT_VERSION}
  COMPATIBILITY SameMajorVersion
)
file(WRITE "${CMAKE_CURRENT_BINARY_DIR}/reactorConfig.cmake"
  "include(\"\${CMAKE_CURRENT_LIST_DIR}/reactorTargets.cmake\")\n")
install(FILES
  "${CMAKE_CURRENT_BINARY_DIR}/reactorConfig.cmake"
  "${CMAKE_CURRENT_BINARY_DIR}/reactorConfigVersion.cmake"
  DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/reactor
)
