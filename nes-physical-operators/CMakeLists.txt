# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# include registrar generation functions
include(${PROJECT_SOURCE_DIR}/cmake/RuntimeRegistrationUtil.cmake)


# Declare the library up front so create_runtime_registry can attach the glue sub-libraries;
# sources are added below once src/ has registered them.
add_library(nes-physical-operators STATIC)
set_target_properties(nes-physical-operators PROPERTIES LINKER_LANGUAGE CXX)

# Runtime registries: entries are static create<Key> / create members on the function classes.
create_runtime_registry(PhysicalFunction nes-physical-operators
        ENTRY_TEMPLATE "&\${PLUGIN_NAME}PhysicalFunction::create\${KEY}"
        HEADER_TEMPLATE "\${PLUGIN_NAME}PhysicalFunction.hpp")

create_runtime_registry(AggregationPhysicalFunction nes-physical-operators
        ENTRY_TEMPLATE "&\${PLUGIN_NAME}AggregationPhysicalFunction::create"
        HEADER_TEMPLATE "\${PLUGIN_NAME}AggregationPhysicalFunction.hpp")

add_subdirectory(src)
get_source(nes-physical-operators NES_PHYSICAL_OPERATORS_SOURCE_FILES)
target_sources(nes-physical-operators PRIVATE ${NES_PHYSICAL_OPERATORS_SOURCE_FILES})
find_package(OpenSSL REQUIRED)
target_link_libraries(nes-physical-operators PUBLIC nes-schema nes-sources nes-sinks nes-nautilus nes-logical-operators nes-input-formatter-provider PRIVATE nes-input-formatters nes-inference-runtime OpenSSL::Crypto)
target_include_directories(nes-physical-operators PUBLIC
        $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
        $<INSTALL_INTERFACE:include/nebulastream/>)

add_subdirectory(rust/cast-to-unix-timestamp)
target_link_libraries(nes-physical-operators PRIVATE nes-rust-timestamp-bindings)
target_link_rust_lib(nes-physical-operators nes_rust_timestamp)

target_sources(nes-physical-operators PRIVATE src/NativeSPathPhysicalOperator.cpp)

# The research baseline is optional. ADA is supplied by the caller.
set(NES_ADA_SOURCE_DIR "" CACHE PATH "Directory containing ADA's S-PATH.h")
if (NES_ADA_SOURCE_DIR)
    if (NOT EXISTS "${NES_ADA_SOURCE_DIR}/S-PATH.h")
        message(FATAL_ERROR "Set NES_ADA_SOURCE_DIR to ADA's code/source directory")
    endif ()
    add_library(nes-ada-spath STATIC src/AdaSPath.cpp)
    target_include_directories(nes-ada-spath PRIVATE include)
    target_include_directories(nes-ada-spath SYSTEM PRIVATE "${NES_ADA_SOURCE_DIR}")
    target_sources(nes-physical-operators PRIVATE src/WindowSPathPhysicalOperator.cpp)
    target_link_libraries(nes-physical-operators PRIVATE nes-ada-spath)
endif ()

add_tests_if_enabled(tests)
nautilus_inline(nes-physical-operators)
