# Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
# SPDX-License-Identifier: MIT

# Strong definitions only. A missing dependency must fail the link instead of
# silently picking up its implementation from the production archive.
add_library(kvclient_test_headers INTERFACE)
target_link_libraries(kvclient_test_headers INTERFACE kvclient_common Threads::Threads)
target_include_directories(kvclient_test_headers INTERFACE
    tests src ../src/trans ../src/client ../src/common/third_party/xxhash)

if("buffer" IN_LIST selected_modules)
    foreach(name buffer_codec_ut buffer_protocol_ut)
        add_executable(kvclient_${name} tests/${name}.cc ${buffer_codec_sources})
        target_link_libraries(kvclient_${name} PRIVATE kvclient_test_headers)
        add_test(NAME kvclient_${name} COMMAND kvclient_${name})
    endforeach()
endif()

if("cpu" IN_LIST selected_modules)
    function(kvclient_cpu_test name)
        add_executable(kvclient_${name} tests/${name}.cc ${ARGN})
        target_include_directories(kvclient_${name} PRIVATE ../src/trans)
        target_link_libraries(kvclient_${name} PRIVATE kvclient_test_headers)
        add_test(NAME kvclient_${name} COMMAND kvclient_${name})
        set_tests_properties(kvclient_${name} PROPERTIES TIMEOUT 30 LABELS "cpu;ut")
    endfunction()
    kvclient_cpu_test(cpu_ut tests/stubs/cpu_appliance.cc src/buffer/buffer_manager.cc ${buffer_codec_sources} ${cpu_sources})

    if(KVCLIENT_ENABLE_CPU_ROCE)
        foreach(name verbs_device_ut verbs_device_driver_ut)
            kvclient_cpu_test(${name} ${cpu_device})
            target_include_directories(kvclient_${name} SYSTEM PRIVATE "${IBVERBS_INCLUDE_DIR}")
        endforeach()
        # Only the driver test supplies its own verbs ABI.
        target_link_libraries(kvclient_verbs_device_ut PRIVATE "${IBVERBS_LIBRARY}")
    endif()
endif()
