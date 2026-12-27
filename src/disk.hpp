// Files, as the storage engine sees them: append-only, readable, durable only after sync().
#pragma once
#include <cstdio>
#include <filesystem>
#include <map>
#include <string>
#include <vector>
#include "bytes.hpp"
#ifdef _WIN32
#include <io.h>
#else
#include <fcntl.h>
#include <unistd.h>
#endif

namespace quasar {

class Disk {
public:
    virtual ~Disk() = default;
    virtual void append(const std::string& name, std::string_view data) = 0;
    virtual void sync(const std::string& name) = 0;
    virtual std::string read(const std::string& name, uint64_t offset, uint64_t length) = 0;
    virtual uint64_t size(const std::string& name) = 0;  // 0 if there is no such file
    virtual void rename(const std::string& from, const std::string& to) = 0;  // atomic, replaces `to`
    virtual void remove(const std::string& name) = 0;
    virtual std::vector<std::string> list() = 0;
};

class RealDisk : public Disk {
public:
    explicit RealDisk(const std::string& folder) : folder_(folder) { std::filesystem::create_directories(folder_); }
    ~RealDisk() override {
        for (auto& [_, f] : open_) std::fclose(f);
    }

    void append(const std::string& name, std::string_view data) override {
        FILE* f = file(name);
        seek(f, 0, SEEK_END);
        if (std::fwrite(data.data(), 1, data.size(), f) != data.size()) fail("write", name);
    }
    void sync(const std::string& name) override {
        FILE* f = file(name);
#ifdef _WIN32
        if (std::fflush(f) || _commit(_fileno(f))) fail("sync", name);
#else
        if (std::fflush(f) || fsync(fileno(f))) fail("sync", name);
#endif
    }
    std::string read(const std::string& name, uint64_t offset, uint64_t length) override {
        FILE* f = file(name);
        std::string data(length, 0);
        seek(f, offset, SEEK_SET);
        if (std::fread(data.data(), 1, length, f) != length) fail("read", name);
        return data;
    }
    uint64_t size(const std::string& name) override {
        auto it = open_.find(name);
        if (it != open_.end()) std::fflush(it->second);
        std::error_code e;
        auto n = std::filesystem::file_size(folder_ / name, e);
        return e ? 0 : n;
    }
    void rename(const std::string& from, const std::string& to) override {
        close(from);
        close(to);
        std::filesystem::rename(folder_ / from, folder_ / to);
        sync_folder();
    }
    void remove(const std::string& name) override {
        close(name);
        std::filesystem::remove(folder_ / name);
    }
    std::vector<std::string> list() override {
        std::vector<std::string> names;
        for (auto& e : std::filesystem::directory_iterator(folder_)) names.push_back(e.path().filename().string());
        return names;
    }

private:
    std::filesystem::path folder_;
    std::map<std::string, FILE*> open_;

    FILE* file(const std::string& name) {
        FILE*& f = open_[name];
        if (!f) {
            bool fresh = !std::filesystem::exists(folder_ / name);
            f = std::fopen((folder_ / name).string().c_str(), "a+b");
            if (!f) open_.erase(name), fail("open", name);
            if (fresh) sync_folder();  // the file's name must survive a crash too
        }
        return f;
    }
    void close(const std::string& name) {
        auto it = open_.find(name);
        if (it == open_.end()) return;
        std::fclose(it->second);
        open_.erase(it);
    }
    static void seek(FILE* f, uint64_t offset, int from) {
#ifdef _WIN32
        _fseeki64(f, (long long)offset, from);
#else
        fseeko(f, (off_t)offset, from);
#endif
    }
    void sync_folder() {
#ifndef _WIN32
        int d = ::open(folder_.c_str(), O_RDONLY);
        if (d >= 0) fsync(d), ::close(d);
#endif
    }
    [[noreturn]] static void fail(const char* what, const std::string& name) {
        throw std::runtime_error(std::string("cannot ") + what + " " + name);
    }
};

}  // namespace quasar
