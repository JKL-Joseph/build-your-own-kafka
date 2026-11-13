#include "../include/data.h"
#include <cstdint>
#include <vector>



void append_uint32(std::vector<uint8_t>& data, uint32_t value) {
    data.push_back((value >> 24) & 0xff);
    data.push_back((value >> 16) & 0xff);
    data.push_back((value >> 8) & 0xff);
    data.push_back((value) & 0xff);
}

void append_int16(std::vector<uint8_t>& data, int16_t value) {
    data.push_back((value >> 8) & 0xff);
    data.push_back((value) & 0xff);
}

bool send_all(int sockfd, const uint8_t* buffer, size_t length) { 
    ssize_t sent = 0;
    while (sent < length) {
        ssize_t n = send(sockfd, buffer + sent, length - sent, 0);
        if (n < 0) {
            if (errno == EINTR) {
                continue;
            }
            std::cerr << "send error: " << strerror(errno) << std::endl;
            return false;
        }
        if (n == 0) {
            std::cerr << "send error: peer closed connection" << std::endl;
            return false;
        }
        sent += n;
    }
    return true;
}

bool recv_all(int fd, uint8_t *buffer, size_t length) { 
    size_t received = 0;
    while (received < length) { 
        ssize_t n = recv(fd, buffer + received, length - received, 0);
        if (n < 0) {
            if (errno == EINTR) {
                continue;
            }
            std::cerr << "recv error: " << strerror(errno) << std::endl;
            return false;
        }
        if (n == 0) {
            std::cerr << "connection closed" << std::endl;
            return false;
        }
        received += n;
    }
    return true;
}

uint32_t read_unsigned_varint(int client_fd) {
    uint32_t req_length_varint = 0;
    for (int i = 0; i < 5; i++) {
        uint8_t byte;
        recv_all(client_fd, &byte, 1);
        // TODO: handle the invalid varint
        req_length_varint |= ((byte & 0x7f) << (i * 7));
        if ((byte & 0x80) == 0) {
            break;
        }
    }
    return req_length_varint;
}

std::string read_compact_string(int client_fd) {
    std::vector<uint8_t> topic_name_buff;
    uint32_t topic_name_len = read_unsigned_varint(client_fd) - 1;
    std::cout << "topic_name_len: " << topic_name_len << std::endl;
    topic_name_buff.resize(topic_name_len);
    recv_all(client_fd, topic_name_buff.data(), topic_name_len);
    return std::string(topic_name_buff.begin(), topic_name_buff.end());
}

std::vector<uint8_t> uint32_to_unsigned_varint(uint32_t value) {
    std::vector<uint8_t> bytes;
    do {
        uint8_t byte = value & 0x7F;
        
        value >>= 7;
        if (value != 0) {
            byte |= 0x80;
        }
        bytes.push_back(byte);
    } while (value != 0);
    return bytes;
}