#include "../include/data.h"

void append_uint32(std::vector<uint8_t>& data, uint32_t value) {
    data.push_back((value >> 24) & 0xff);
    data.push_back((value >> 16) & 0xff);
    data.push_back((value >> 8) & 0xff);
    data.push_back((value) & 0xff);
}