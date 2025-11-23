#include <iostream>
#include <pthread.h>
#include <chrono>
#include <cstdlib>
#include <ctime>

#include "httplib.h"

#define KEY_LEN 8
#define VAL_LEN 8

using namespace std;

void random_string(char *buf, size_t len) {
    static const char charset[] =
        "abcdefghijklmnopqrstuvwxyz"
        "ABCDEFGHIJKLMNOPQRSTUVWXYZ"
        "0123456789";
    if (len == 0) return;
    for (size_t i = 0; i < len - 1; i++) {
        int r = rand() % (sizeof(charset) - 1);
        buf[i] = charset[r];
    }
    buf[len - 1] = '\0';
}

struct WorkerCtx {
    long tid;
    uint64_t success = 0;
    uint64_t fail = 0;
    long double latency_us_sum = 0.0L; 
};

bool g_stop = false;

void* put_all(void *arg) {
    WorkerCtx *ctx = (WorkerCtx*)arg;
    long tid = ctx->tid;

    unsigned int seed = (unsigned int)time(NULL) ^ (tid * 1337);
    srand(seed);

    httplib::Client cli("localhost", 8080);
    char key[KEY_LEN + 1];
    char val[VAL_LEN];

    while (!g_stop) {
        key[0] = '/';
        random_string(key + 1, KEY_LEN);

        random_string(val, VAL_LEN);

        auto start = chrono::steady_clock::now();
        auto res = cli.Post(key, val, "text/plain");
        auto end = chrono::steady_clock::now();

        long double dt_us = chrono::duration_cast<chrono::microseconds>(end - start).count();

        if (!res) {
            // network failure
            ctx->fail++;
            continue;
        }

        int status = res->status;
        if (status == 201) {
            ctx->success++;
            ctx->latency_us_sum += dt_us;
        } else if (status == 409) {
            // key already present, try PUT 
            auto start2 = chrono::steady_clock::now();
            auto res1 = cli.Put(key, val, "text/plain");
            auto end2 = chrono::steady_clock::now();
            long double dt2_us =
                chrono::duration_cast<chrono::microseconds>(end2 - start2).count();

            if (res1 && res1->status == 201) {
                ctx->success++;
                ctx->latency_us_sum += dt2_us;
            } else {
                ctx->fail++;
            }
        } else {
            // unexpected HTTP status
            ctx->fail++;
        }
    }
    return nullptr;
}

string popular_keys[] = {"foo", "bar", "baz", "hello", "world", "jinx"};
string popular_vals[] = {"bar", "foo", "yolo", "bozo", "lmao", "it"};

void preload_popular_keys() {
    httplib::Client cli("localhost", 8080);

    for (int i = 0; i < 6; i++) {
        cli.Post(("/" + popular_keys[i]), popular_vals[i], "text/plain");
    }
}

void* get_popular(void* arg) {
    WorkerCtx *ctx = (WorkerCtx*)arg;
    long tid = ctx->tid;

    unsigned int seed = (unsigned int)time(NULL) ^ (tid * 1337);
    srand(seed);

    httplib::Client cli("localhost", 8080);
    while(!g_stop) {
        int key_idx = rand() % 6;

        auto start = chrono::steady_clock::now();
        auto res = cli.Get("/" + popular_keys[key_idx]);
        auto end = chrono::steady_clock::now();

        long double dt_us = chrono::duration_cast<chrono::microseconds>(end - start).count();

        if (!res) {
            // network failure
            ctx->fail++;
            continue;
        }

        int status = res->status;
        if (status == 200) {
            ctx->success++;
            ctx->latency_us_sum += dt_us;
        } else {
            // unexpected HTTP status
            ctx->fail++;
        }
    }
    return nullptr;
}

int main(int argc, char **argv) {
    if (argc < 4) {
        cerr << "Usage: " << argv[0] << " <num_threads> <duration_sec> <workloadtype>\n";
        return 1;
    }

    int num_threads = atoi(argv[1]);
    int duration = atoi(argv[2]);
    int workload = atoi(argv[3]);

    // 0 -> PUT ALL
    // 1 -> GET POPULAR
    if (workload == 1) {
        preload_popular_keys();
    }

    if (num_threads <= 0 || duration <= 0) {
        cerr << "Invalid num_threads or duration\n";
        return 1;
    }

    cout << "Starting " << num_threads
         << " threads for " << duration << " seconds\n";

    // allocate arrays
    pthread_t *pid = new pthread_t[num_threads];
    WorkerCtx *ctx = new WorkerCtx[num_threads];

    auto t_start = chrono::steady_clock::now();

    for (long i = 0; i < num_threads; i++) {
        ctx[i].tid = i;
        int rc;
        if (workload == 0)
            rc = pthread_create(&pid[i], NULL, put_all, (void *)&ctx[i]);
        else
            rc = pthread_create(&pid[i], NULL, get_popular, (void *)&ctx[i]);

        if (rc != 0) {
            cerr << "Failed to create thread " << i << ", rc=" << rc << endl;
        }
    }

    sleep(duration);
    g_stop = true;

    for (int i = 0; i < num_threads; i++)
        pthread_join(pid[i], NULL);

    auto t_end = chrono::steady_clock::now();
    double run_sec = chrono::duration_cast<chrono::duration<double>>(t_end - t_start).count();

    // aggregate stats
    uint64_t total_success = 0;
    uint64_t total_fail = 0;
    long double total_latency_us = 0.0L;

    for (int i = 0; i < num_threads; i++) {
        total_success += ctx[i].success;
        total_fail += ctx[i].fail;
        total_latency_us += ctx[i].latency_us_sum;
    }

    cout << "Done\n";
    cout << "Run time: " << run_sec << " s\n";
    cout << "Total success: " << total_success << "\n";
    cout << "Total fail: " << total_fail << "\n";

    if (total_success > 0) {
        double throughput = (double)total_success / run_sec; // req/s
        double avg_latency_ms =
            (double)(total_latency_us / (long double)total_success) / 1000.0; // us -> ms

        cout << "Average throughput: " << throughput << " req/s\n";
        cout << "Average latency: " << avg_latency_ms << " ms\n";
    } else {
        cout << "No successful requests; cannot compute latency.\n";
    }

    delete[] pid;
    delete[] ctx;

    return 0;
}
