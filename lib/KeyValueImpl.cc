/**
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
#include "KeyValueImpl.h"

#include <pulsar/Schema.h>

#include <cstring>

#include "SharedBuffer.h"

using namespace pulsar;

namespace pulsar {

std::shared_ptr<KeyValueImpl> KeyValueImpl::decode(SharedBuffer payload, KeyValueEncodingType encodingType) {
    auto result = std::make_shared<KeyValueImpl>();
    if (encodingType != KeyValueEncodingType::INLINE) {
        result->valueBuffer_ = std::move(payload);
        return result;
    }

    auto readField = [&payload](SharedBuffer &field) {
        uint32_t size;
        if (payload.readableBytes() < sizeof(size)) {
            return false;
        }
        std::memcpy(&size, payload.data(), sizeof(size));
        payload.consume(sizeof(size));
        size = ntohl(size);
        if (size == INVALID_SIZE) {
            return true;
        }
        if (size > payload.readableBytes()) {
            return false;
        }
        field = payload.slice(0, size);
        payload.consume(size);
        return true;
    };

    SharedBuffer key;
    if (!readField(key)) {
        return nullptr;
    }
    if (key.readable()) {
        result->key_.assign(key.data(), key.readableBytes());
    }
    if (!readField(result->valueBuffer_)) {
        return nullptr;
    }
    return result;
}

KeyValueImpl::KeyValueImpl(std::string &&key, std::string &&value)
    : key_(std::move(key)), valueBuffer_(SharedBuffer::take(std::move(value))) {}

SharedBuffer KeyValueImpl::getContent(KeyValueEncodingType keyValueEncodingType) {
    if (keyValueEncodingType == KeyValueEncodingType::INLINE) {
        auto keySize = key_.length();
        auto valueSize = valueBuffer_.readableBytes();
        auto buffSize = sizeof(keySize) + keySize + sizeof(valueSize) + valueSize;
        SharedBuffer buffer = SharedBuffer::allocate(buffSize);
        buffer.writeUnsignedInt(keySize == 0 ? INVALID_SIZE : keySize);
        buffer.write(key_.c_str(), keySize);

        buffer.writeUnsignedInt(valueSize == 0 ? INVALID_SIZE : valueSize);
        buffer.write(valueBuffer_.data(), valueSize);

        return buffer;
    } else {
        return SharedBuffer::copyFrom(valueBuffer_, valueBuffer_.readableBytes());
    }
}

std::string KeyValueImpl::getKey() const { return key_; }

const void *KeyValueImpl::getValue() const { return valueBuffer_.data(); }

size_t KeyValueImpl::getValueLength() const { return valueBuffer_.readableBytes(); }

std::string KeyValueImpl::getValueAsString() const {
    return std::string(valueBuffer_.data(), valueBuffer_.readableBytes());
}

}  // namespace pulsar
