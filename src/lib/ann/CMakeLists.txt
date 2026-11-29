include(CheckCXXSourceCompiles)
include(CMakePushCheckState)

# The ANN adapter needs C++20 language and library features. CMake's
# cxx_std_20 compile feature only checks support for a language mode.
cmake_push_check_state()
string(APPEND CMAKE_REQUIRED_FLAGS " -std=c++20")
check_cxx_source_compiles([=[
    #include <concepts>
    #include <memory>
    #include <span>
    static_assert(std::same_as<std::span<int>::element_type, int>);
    int main()
    {
        int value = std::make_obj_using_allocator<int>(std::allocator<int>{}, 0);
        return std::span<int>(&value, 1).front();
    }
]=] HAVE_ANN_CXX20)
cmake_pop_check_state()
if(NOT HAVE_ANN_CXX20)
    message(FATAL_ERROR
        "The USearch ANN backend requires a C++20 compiler and standard "
        "library with concepts, std::span and std::make_obj_using_allocator.")
endif()

add_library(ann STATIC ann_numeric.c ann_flat.c ann_vector.c)
target_link_libraries(ann m mp_embedding)

add_library(ann_usearch STATIC ann_usearch.cc)
target_compile_features(ann_usearch PRIVATE cxx_std_20)
target_include_directories(ann_usearch SYSTEM PRIVATE
                           ${PROJECT_SOURCE_DIR}/third_party/USearch/include
                           ${PROJECT_SOURCE_DIR}/third_party/USearch/c)
target_link_libraries(ann_usearch ann)

add_library(ann_backends STATIC ann_registry.c)
target_link_libraries(ann_backends ann_usearch ann)
