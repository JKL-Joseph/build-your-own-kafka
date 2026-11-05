#ifndef DATA_H
#define DATA_H
#include <stdint.h>
#include <array>
#include <vector>
#include <sys/socket.h>

void append_uint32(std::vector<uint8_t>& data, uint32_t value);

#endif