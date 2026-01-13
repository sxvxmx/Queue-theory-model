#include <mpi.h>
#include <iostream>
#include <vector>
#include <queue>
#include <random>
#include <thread>
#include <chrono>
#include <iomanip>

// --- Configuration ---
const int NUM_GENERATORS = 1;           // Fixed number of generators
const double LAMBDA = 100;              // Arrival rate (per generator)
const double MU = 1000;                 // Service rate (per worker)
const int TOTAL_TASKS_PER_GEN = 1000;   // Tasks to generate per generator before stopping

// --- Message Tags ---
const int TAG_NEW_TASK = 1;
const int TAG_TASK_DONE = 2;
const int TAG_ASSIGN_TASK = 3;
const int TAG_GEN_DONE = 4;
const int TAG_TERMINATE = 5;

double GLOBAL_TIME_OFFSET = 0.0;

// Returns the offset to add to MPI_Wtime() to match Rank 0
double sync_clock(int rank, int root) {
    if (rank == root) {
        int size;
        MPI_Comm_size(MPI_COMM_WORLD, &size);
        
        // Handle sync requests from all other ranks
        for (int i = 0; i < size; i++) {
            if (i == root) 
                continue;
            double dummy;
            MPI_Status status;
            
            // Ping logic
            MPI_Recv(&dummy, 1, MPI_DOUBLE, i, 999, MPI_COMM_WORLD, &status);
            double master_time = MPI_Wtime();
            MPI_Send(&master_time, 1, MPI_DOUBLE, i, 999, MPI_COMM_WORLD);
        }
        return 0.0;
    } else {
        // Worker initiates sync
        double t1 = MPI_Wtime();
        double dummy = 0;
        
        // Send ping
        MPI_Send(&dummy, 1, MPI_DOUBLE, root, 999, MPI_COMM_WORLD);
        double t2;
        MPI_Recv(&t2, 1, MPI_DOUBLE, root, 999, MPI_COMM_WORLD, MPI_STATUS_IGNORE);
        double t3 = MPI_Wtime();
        
        // Calculate offset
        double rtt = t3 - t1;
        double latency = rtt / 2.0;
        double offset = t2 - (t1 + latency);
        
        return offset;
    }
}

// --- Generator Logic ---
void run_generator(int rank, int size) {
    std::mt19937 rng(rank * std::chrono::system_clock::now().time_since_epoch().count());
    std::exponential_distribution<double> arrival_dist(LAMBDA);

    for (int i = 0; i < TOTAL_TASKS_PER_GEN; i++) {
        // 1. Simulate Inter-arrival time (Sleep)
        double sleep_duration = arrival_dist(rng);
        std::this_thread::sleep_for(std::chrono::duration<double>(sleep_duration));

        // 2. Send Task Creation Timestamp to Scheduler (Rank 0)
        double creation_time = MPI_Wtime() + GLOBAL_TIME_OFFSET;
        MPI_Send(&creation_time, 1, MPI_DOUBLE, 0, TAG_NEW_TASK, MPI_COMM_WORLD);
    }
    // Notify Scheduler that this generator is finished
    MPI_Send(nullptr, 0, MPI_INT, 0, TAG_GEN_DONE, MPI_COMM_WORLD);
}

// --- Worker Logic ---
void run_worker(int rank) {
    std::mt19937 rng(rank * std::chrono::system_clock::now().time_since_epoch().count());
    std::exponential_distribution<double> service_dist(MU);
    while (true) {
        MPI_Status status;
        double task_data[2]; // [creation_time, start_service_time]
        MPI_Recv(task_data, 2, MPI_DOUBLE, 0, MPI_ANY_TAG, MPI_COMM_WORLD, &status);

        if (status.MPI_TAG == TAG_TERMINATE) {
            break;
        } else if (status.MPI_TAG == TAG_ASSIGN_TASK) {
            // 1. Simulate Processing (Service Time)
            double service_time = service_dist(rng);
            std::this_thread::sleep_for(std::chrono::duration<double>(service_time));

            // 2. Report completion to Scheduler
            MPI_Send(&task_data[0], 1, MPI_DOUBLE, 0, TAG_TASK_DONE, MPI_COMM_WORLD);
        }
    }
}

// --- Scheduler Logic ---
void run_scheduler(int size) {
    int num_workers = size - 1 - NUM_GENERATORS;
    if (num_workers < 1) {
        std::cerr << "Error: Not enough nodes for workers. Need at least " << NUM_GENERATORS + 2 << " processes." << std::endl;
        MPI_Abort(MPI_COMM_WORLD, 1);
    }

    std::queue<double> task_queue;      // Stores creation_time of waiting tasks
    std::vector<int> idle_workers;      // List of available worker ranks
    
    // Initialize all workers as idle
    for (int i = NUM_GENERATORS + 1; i < size; i++) {
        idle_workers.push_back(i);
    }

    int active_generators = NUM_GENERATORS;
    int total_tasks_processed = 0;
    double total_wait_time = 0.0;
    double total_system_time = 0.0;
    
    std::cout << "--- M/M/c Simulation Started ---" << std::endl;
    std::cout << "Workers (c): " << num_workers << " | Generators: " << NUM_GENERATORS << std::endl;
    std::cout << "--------------------------------" << std::endl;

    while (active_generators > 0 || !task_queue.empty() || idle_workers.size() < num_workers) {
        MPI_Status status;
        double buffer;
        
        // Wait for any message
        MPI_Recv(&buffer, 1, MPI_DOUBLE, MPI_ANY_SOURCE, MPI_ANY_TAG, MPI_COMM_WORLD, &status);

        if (status.MPI_TAG == TAG_NEW_TASK) {
            task_queue.push(buffer);
        } 
        else if (status.MPI_TAG == TAG_TASK_DONE) {
            double end_time = MPI_Wtime();
            double creation_time = buffer;
            idle_workers.push_back(status.MPI_SOURCE);
            
            // Metrics update
            total_tasks_processed++;
            total_system_time += (end_time - creation_time);

            // Real-time stats every 10 tasks
            if (total_tasks_processed % 10 == 0) {
                 std::cout << "[Metrics] Processed: " << total_tasks_processed 
                           << " | Queue Len: " << task_queue.size() 
                           << " | Avg Response Time: " << std::fixed << std::setprecision(8) 
                           << (total_system_time / total_tasks_processed) << "s" << std::endl;
            }
        } 
        else if (status.MPI_TAG == TAG_GEN_DONE) {
            active_generators--;
            std::cout << "[Info] A Generator has finished. Active left: " << active_generators << std::endl;
        }

        // --- Queue logic ---
        while (!task_queue.empty() && !idle_workers.empty()) {
            int worker_rank = idle_workers.back();
            idle_workers.pop_back();
            double creation_time = task_queue.front();
            task_queue.pop();
            double start_service_time = MPI_Wtime();
            
            // Calculate Wait Time (Time in queue W_q)
            total_wait_time += (start_service_time - creation_time);

            // Send task to worker
            double payload[2] = {creation_time, start_service_time};
            MPI_Send(payload, 2, MPI_DOUBLE, worker_rank, TAG_ASSIGN_TASK, MPI_COMM_WORLD);
        }
    }

    std::cout << "--- Simulation Finished ---" << std::endl;
    std::cout << "Total Tasks: " << total_tasks_processed << std::endl;
    std::cout << "Avg Queue Wait: " << (total_wait_time / total_tasks_processed) << "s" << std::endl;
    std::cout << "Avg System Time: " << std::fixed << std::setprecision(8) << (total_system_time / total_tasks_processed) << "s" << std::endl;

    // Terminate Workers
    for (int i = NUM_GENERATORS + 1; i < size; i++) {
        MPI_Send(nullptr, 0, MPI_INT, i, TAG_TERMINATE, MPI_COMM_WORLD);
    }
}

// --- Main ---
int main(int argc, char** argv) {
    MPI_Init(&argc, &argv);

    int rank, size;
    MPI_Comm_rank(MPI_COMM_WORLD, &rank);
    MPI_Comm_size(MPI_COMM_WORLD, &size);

    // Sync
    MPI_Barrier(MPI_COMM_WORLD); 
    GLOBAL_TIME_OFFSET = sync_clock(rank, 0); 
    MPI_Barrier(MPI_COMM_WORLD);

    if (size < NUM_GENERATORS + 2) {
        if (rank == 0) std::cerr << "Please run with at least " << NUM_GENERATORS + 2 << " processes." << std::endl;
        MPI_Finalize();
        return 0;
    }

    if (rank == 0) {
        run_scheduler(size);
    } else if (rank <= NUM_GENERATORS) {
        run_generator(rank, size);
    } else {
        run_worker(rank);
    }

    MPI_Finalize();
    return 0;
}