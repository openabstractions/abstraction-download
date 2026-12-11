cmake_minimum_required(VERSION 3.16)

if(CMAKE_SOURCE_DIR STREQUAL CMAKE_CURRENT_SOURCE_DIR)
    project(abstraction_download LANGUAGES CXX VERSION 0.9.0)
    set(ABSTRACTION_DOWNLOAD_STANDALONE ON)
else()
    set(ABSTRACTION_DOWNLOAD_STANDALONE OFF)
endif()

include(GNUInstallDirs)
include(CMakePackageConfigHelpers)
# The generated request vocabulary: header-only, standard library only.
add_library(abstraction_download_request INTERFACE)
add_library(abstraction::download_request ALIAS abstraction_download_request)
set_target_properties(abstraction_download_request PROPERTIES EXPORT_NAME download_request)
target_compile_features(abstraction_download_request INTERFACE cxx_std_17)
target_include_directories(abstraction_download_request INTERFACE
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}>
    $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>)
install(TARGETS abstraction_download_request EXPORT abstraction_download_requestTargets)
install(DIRECTORY abstraction/download/request DESTINATION ${CMAKE_INSTALL_INCLUDEDIR}/abstraction/download)
set(request_config_dir ${CMAKE_INSTALL_LIBDIR}/cmake/abstraction_download_request)
install(EXPORT abstraction_download_requestTargets NAMESPACE abstraction:: DESTINATION ${request_config_dir})
configure_package_config_file(cmake/abstraction_download_requestConfig.cmake.in
    ${CMAKE_CURRENT_BINARY_DIR}/abstraction_download_requestConfig.cmake
    INSTALL_DESTINATION ${request_config_dir})
write_basic_package_version_file(${CMAKE_CURRENT_BINARY_DIR}/abstraction_download_requestConfigVersion.cmake
    VERSION 0.9.0 COMPATIBILITY SameMinorVersion)
install(FILES ${CMAKE_CURRENT_BINARY_DIR}/abstraction_download_requestConfig.cmake
    ${CMAKE_CURRENT_BINARY_DIR}/abstraction_download_requestConfigVersion.cmake DESTINATION ${request_config_dir})

# The generated download operator (abstraction.download/operator@1, DL-O1):
# header-only, over the job acceptance records and the shared IPC transport.
if(NOT TARGET abstraction::job_acceptance)
    find_package(abstraction_job_acceptance CONFIG QUIET)
endif()
if(NOT TARGET abstraction::job_acceptance AND EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/../../abstraction-job/cpp/CMakeLists.txt")
    add_subdirectory(../../abstraction-job/cpp abstraction_job-build)
endif()
if(NOT TARGET abstraction::job_acceptance)
    message(FATAL_ERROR "Install abstraction_job_acceptance or provide sibling abstraction-job. Nothing is fetched.")
endif()
add_library(abstraction_download_operators INTERFACE)
add_library(abstraction::download_operators ALIAS abstraction_download_operators)
set_target_properties(abstraction_download_operators PROPERTIES EXPORT_NAME download_operators)
target_compile_features(abstraction_download_operators INTERFACE cxx_std_17)
target_include_directories(abstraction_download_operators INTERFACE
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}>
    $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>)
target_link_libraries(abstraction_download_operators INTERFACE abstraction::job_acceptance)
install(TARGETS abstraction_download_operators EXPORT abstraction_download_operatorsTargets)
install(DIRECTORY abstraction/download/operators DESTINATION ${CMAKE_INSTALL_INCLUDEDIR}/abstraction/download)
set(operators_config_dir ${CMAKE_INSTALL_LIBDIR}/cmake/abstraction_download_operators)
install(EXPORT abstraction_download_operatorsTargets NAMESPACE abstraction:: DESTINATION ${operators_config_dir})
configure_package_config_file(cmake/abstraction_download_operatorsConfig.cmake.in
    ${CMAKE_CURRENT_BINARY_DIR}/abstraction_download_operatorsConfig.cmake
    INSTALL_DESTINATION ${operators_config_dir})
write_basic_package_version_file(${CMAKE_CURRENT_BINARY_DIR}/abstraction_download_operatorsConfigVersion.cmake
    VERSION 0.9.0 COMPATIBILITY SameMinorVersion)
install(FILES ${CMAKE_CURRENT_BINARY_DIR}/abstraction_download_operatorsConfig.cmake
    ${CMAKE_CURRENT_BINARY_DIR}/abstraction_download_operatorsConfigVersion.cmake DESTINATION ${operators_config_dir})
