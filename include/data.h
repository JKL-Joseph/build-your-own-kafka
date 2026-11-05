#ifndef DATA_H
#define DATA_H
#include <stdint.h>
#include <array>
#include <vector>
#include <sys/socket.h>
#include <errno.h>
#include <string.h>
#include <cstring>
#include <cstdint>
#include <iostream>
void append_uint32(std::vector<uint8_t>& data, uint32_t value);
bool send_all(int sockfd, const uint8_t* data, size_t length);
bool recv_all(int sockfd, uint8_t* data, size_t length);
#endif