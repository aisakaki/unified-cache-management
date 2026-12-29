cmake_minimum_required(VERSION 3.18)
project(kvclient LANGUAGES CXX)

# This SDK target is standalone. Module-only builds retain the individual header checks.
set(KVCLIENT_MODULE "all" CACHE STRING "Module to check or all")
set(modules common view router scheduler transport worker connection buffer cpu npu fake completion pipeline instance)
if(NOT KVCLIENT_MODULE STREQUAL "all" AND NOT KVCLIENT_MODULE IN_LIST modules)
    message(FATAL_ERROR "Unknown KVCLIENT_MODULE: ${KVCLIENT_MODULE}")
endif()
if(KVCLIENT_MODULE STREQUAL "all")
    set(selected_modules ${modules})
elseif(KVCLIENT_MODULE STREQUAL "transport")
    set(selected_modules transport worker pipeline completion)
else()
    set(selected_modules ${KVCLIENT_MODULE})
endif()

# Keep both SDK headers together and separate from the production 8-byte SDK.
set(sdk_input "${CMAKE_CURRENT_SOURCE_DIR}/../include")
set(sdk16 "${CMAKE_CURRENT_BINARY_DIR}/sdk16")
set_property(DIRECTORY APPEND PROPERTY CMAKE_CONFIGURE_DEPENDS "${sdk_input}/kv_types.h")
file(READ "${sdk_input}/kv_types.h" types)
set(key_decl "constexpr std::size_t kCacheKeySizeBytes = ")
string(REPLACE "${key_decl}8;" "${key_decl}16;" types16 "${types}")
if(NOT types16 MATCHES "kCacheKeySizeBytes = 16;")
    message(FATAL_ERROR "Unknown SDK key declaration. Review the northbound contract.")
endif()

configure_file("${sdk_input}/kv_client.h" "${sdk16}/kv_client.h" COPYONLY)
file(GENERATE OUTPUT "${sdk16}/kv_types.h" CONTENT "${types16}")

add_library(kvclient_common INTERFACE)
target_compile_features(kvclient_common INTERFACE cxx_std_17)
target_include_directories(kvclient_common INTERFACE include "${sdk16}")

# Each translation unit includes just one header, without a PCH or unity build.
function(kvclient_probe target)
    set(probes)
    foreach(header IN LISTS ARGN)
        string(MAKE_C_IDENTIFIER "${target}_${header}" stem)
        set(path "${CMAKE_CURRENT_BINARY_DIR}/${stem}.cc")
        file(GENERATE OUTPUT "${path}" CONTENT "#include <${header}>\n")
        list(APPEND probes "${path}")
    endforeach()
    add_library(${target} OBJECT ${probes})
    target_link_libraries(${target} PRIVATE kvclient_common)
    set_target_properties(${target} PROPERTIES UNITY_BUILD OFF DISABLE_PRECOMPILE_HEADERS ON)
endfunction()

# The common selection builds only the SDK and shared header probes.
kvclient_probe(kvclient_headers kv_client.h kv_types.h kvclient/base.h kvclient/view.h
               kvclient/transport_provider.h kvclient/fake_provider.h kvclient/tasks.h kvclient/dispatch.h kvclient/wire.h)

# Check public and private headers separately for each selected module.
function(kvclient_module name public_header)
    if(NOT name IN_LIST selected_modules)
        return()
    endif()
    set(target kvclient_${name})
    kvclient_probe(${target} ${ARGN})
    target_include_directories(${target} PRIVATE src)
    if(public_header)
        kvclient_probe(${target}_public kvclient/${public_header})
        add_dependencies(${target} ${target}_public)
    endif()
endfunction()

kvclient_module(view view_manager.h view/view_manager_impl.h)
kvclient_module(router router.h router/router_impl.h)
kvclient_module(scheduler scheduler.h scheduler/scheduler_impl.h)
kvclient_module(connection connection_manager.h connection/connection_manager_impl.h)
kvclient_module(buffer buffer_manager.h buffer/buffer_manager_impl.h)
kvclient_module(cpu cpu_provider.h provider/cpu/cpu_provider_impl.h)
kvclient_module(npu npu_provider.h provider/npu/npu_provider_impl.h provider/npu/device.h)
if("fake" IN_LIST selected_modules)
    kvclient_probe(kvclient_fake kvclient/fake_provider.h)
endif()
kvclient_module(pipeline send_pipeline.h transport/send_pipeline_impl.h)
kvclient_module(transport transport.h transport/transport_impl.h transport/inflight_nodes.h)
# Worker and completion are private to Transport. Keep their standalone checks.
kvclient_module(worker "" transport/worker.h transport/worker_impl.h)
kvclient_module(completion "" transport/completion_looper.h transport/write_rsp_looper.h
                transport/write_rsp_looper_impl.h)
if(TARGET kvclient_transport)
    add_dependencies(kvclient_transport kvclient_worker kvclient_pipeline kvclient_completion)
endif()

kvclient_module(instance "" kv_client_instance.h)

# Keep compile-time ownership and northbound API checks independent of the library.
if(KVCLIENT_MODULE STREQUAL "all")
    add_library(kvclient_contracts OBJECT tests/contracts.cc tests/northbound.cc)
    target_include_directories(kvclient_contracts PRIVATE src)
    target_link_libraries(kvclient_contracts PRIVATE kvclient_common)
    set_target_properties(kvclient_contracts PROPERTIES UNITY_BUILD OFF DISABLE_PRECOMPILE_HEADERS ON)
endif()

option(KVCLIENT_ENABLE_CPU_ROCE "Build the Linux libibverbs CPU-RoCE driver" OFF)
# Compile the shared wire protocol with this target's isolated 16-byte SDK.
set(buffer_codec_sources src/buffer/kv_codec.cc ../src/trans/proto/kv_protocol.cc)
if(CMAKE_CXX_COMPILER_ID STREQUAL "GNU" AND CMAKE_CXX_COMPILER_VERSION VERSION_LESS 10)
    set_property(SOURCE ../src/trans/proto/kv_protocol.cc APPEND PROPERTY
                 COMPILE_OPTIONS -Wno-error=attributes)
endif()
set(cpu_sources
    src/provider/cpu/cpu_provider.cc
    src/provider/cpu/connection.cc
    src/provider/cpu/send.cc
    src/provider/cpu/roce_wire.cc
    src/provider/cpu/roce_tcp_channel.cc)
if(KVCLIENT_ENABLE_CPU_ROCE)
    find_path(IBVERBS_INCLUDE_DIR infiniband/verbs.h REQUIRED)
    find_library(IBVERBS_LIBRARY NAMES ibverbs REQUIRED)
    set(cpu_device src/provider/cpu/verbs_device.cc)
else()
    set(cpu_device src/provider/cpu/no_verbs.cc)
endif()

include(CTest)
if(BUILD_TESTING OR KVCLIENT_MODULE STREQUAL "all")
    find_package(Threads REQUIRED)
endif()
if(BUILD_TESTING)
    include(tests/modules.cmake)
endif()

if(NOT KVCLIENT_MODULE STREQUAL "all")
    return()
endif()

add_library(kvclient_core OBJECT
    ${cpu_sources}
    ../src/client/key_resolver.cc
    src/config.cc
    src/kv_client_instance.cc
    src/router/router.cc
    src/view/view_manager.cc
    src/view/view_io.cc
    src/connection/connection.cc
    src/connection/connection_manager.cc
    src/scheduler/scheduler.cc
    src/buffer/buffer_manager.cc
    ${buffer_codec_sources}
    src/provider/fake/fake_provider.cc
    src/transport/transport.cc
    src/transport/inflight_nodes.cc
    src/transport/send_pipeline.cc
    src/transport/worker.cc
    src/transport/completion_looper.cc
    src/transport/write_rsp_looper.cc)
target_include_directories(kvclient_core PRIVATE src ../src/client ../src/trans ../src/common/third_party/xxhash)
target_link_libraries(kvclient_core PRIVATE kvclient_common Threads::Threads)
set_target_properties(kvclient_core PROPERTIES POSITION_INDEPENDENT_CODE ON)

add_library(kvclient STATIC $<TARGET_OBJECTS:kvclient_core> ${cpu_device})
add_library(kvclient::kvclient ALIAS kvclient)
target_include_directories(kvclient PRIVATE src)
if(KVCLIENT_ENABLE_CPU_ROCE)
    target_include_directories(kvclient SYSTEM PRIVATE "${IBVERBS_INCLUDE_DIR}")
    target_link_libraries(kvclient PRIVATE "${IBVERBS_LIBRARY}")
endif()
target_link_libraries(kvclient PUBLIC kvclient_common Threads::Threads)
set_target_properties(kvclient PROPERTIES POSITION_INDEPENDENT_CODE ON)

if(BUILD_TESTING)
    function(kvclient_test name)
        add_executable(kvclient_${name} tests/${name}.cc)
        target_include_directories(kvclient_${name} PRIVATE src ../src/client ../src/trans)
        target_link_libraries(kvclient_${name} PRIVATE kvclient)
        add_test(NAME kvclient_${name} COMMAND kvclient_${name})
        set_tests_properties(kvclient_${name} PROPERTIES TIMEOUT 90)
    endfunction()
    # The disk fixture replaces only the device boundary. The SDK and provider are production objects.
    foreach(name runtime_cpu qualification_faults)
        add_executable(kvclient_${name} tests/${name}.cc tests/stubs/cpu_appliance.cc
                       $<TARGET_OBJECTS:kvclient_core>)
        target_link_libraries(kvclient_${name} PRIVATE kvclient_test_headers)
        add_test(NAME kvclient_${name} COMMAND kvclient_${name})
        set_tests_properties(kvclient_${name} PROPERTIES TIMEOUT 90 LABELS cpu)
    endforeach()

    # Explicitly invoked only on an isolated RDMA test network. Both processes
    # use libibverbs. The appliance never links the client or its device stub.
    if(KVCLIENT_ENABLE_CPU_ROCE)
        add_executable(kvclient_rxe_client tests/rxe_client.cc)
        target_link_libraries(kvclient_rxe_client PRIVATE kvclient::kvclient)
        add_executable(kvclient_rxe_appliance tests/rxe_appliance.cc
                       src/provider/cpu/roce_wire.cc src/provider/cpu/roce_tcp_channel.cc)
        target_include_directories(kvclient_rxe_appliance PRIVATE src)
        target_include_directories(kvclient_rxe_appliance SYSTEM PRIVATE "${IBVERBS_INCLUDE_DIR}")
        target_link_libraries(kvclient_rxe_appliance PRIVATE kvclient_common Threads::Threads
                              "${IBVERBS_LIBRARY}")
    endif()

    kvclient_test(runtime_control)
    kvclient_test(runtime_storage)
    kvclient_test(runtime_transport)
    kvclient_test(runtime_sdk)
    kvclient_test(runtime_stress)
    kvclient_test(qualification_control)
    kvclient_test(qualification_sdk)
    kvclient_test(qualification_scale)
    set_tests_properties(kvclient_qualification_scale PROPERTIES TIMEOUT 180 RUN_SERIAL TRUE)
    set_property(TEST kvclient_qualification_control kvclient_qualification_sdk
                 kvclient_qualification_scale
                 kvclient_qualification_faults APPEND PROPERTY LABELS qualification)

    # Exercise the same public headers and library that an external consumer uses.
    add_executable(kvclient_roundtrip examples/roundtrip.cc)
    target_link_libraries(kvclient_roundtrip PRIVATE kvclient::kvclient)
    add_test(NAME kvclient_roundtrip COMMAND kvclient_roundtrip "${CMAKE_CURRENT_SOURCE_DIR}/examples/host.cfg")
    set_tests_properties(kvclient_roundtrip PROPERTIES TIMEOUT 30)

    # Deliberately link the old 8-byte resolver in a separate executable.
    add_executable(kvclient_legacy_key tests/legacy_key.cc ../src/client/key_resolver.cc)
    target_compile_features(kvclient_legacy_key PRIVATE cxx_std_17)
    target_include_directories(kvclient_legacy_key PRIVATE
        ../include ../src/client ../src/common/third_party/xxhash)
    add_test(NAME kvclient_legacy_key COMMAND kvclient_legacy_key)
endif()
