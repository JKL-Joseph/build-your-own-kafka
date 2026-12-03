#ifndef PRODUCE_API_H
#define PRODUCE_API_H
#include "data.h"
#include "metadata_manager.h"

class ProduceApi {
public:
    ProduceApi() = default;
    ~ProduceApi() = default;

    std::vector<uint8_t> build_produce_response_body();

private:

private:

};
#endif