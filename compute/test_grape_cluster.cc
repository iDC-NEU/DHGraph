#include <iostream>

#include <mpi.h>

#include "grape/communication/sync_comm.h"
#include "grape/grape.h"

int main(int argc, char** argv) {
  grape::InitMPIComm();

  {
    // CommSpec owns a host-local communicator created by MPI_Comm_split.
    // Destroy it before MPI_Finalize so its destructor may call MPI_Comm_free.
    grape::CommSpec comm_spec;
    comm_spec.Init(MPI_COMM_WORLD);
    MPI_Barrier(MPI_COMM_WORLD);

    std::cout << "[libgrape smoke] worker=" << comm_spec.worker_id()
              << " fragment=" << comm_spec.fid()
              << " fragment_count=" << comm_spec.fnum() << std::endl;

    MPI_Barrier(MPI_COMM_WORLD);
    if (comm_spec.worker_id() == grape::kCoordinatorRank) {
      std::cout << "[libgrape smoke] cluster communication is ready"
                << std::endl;
    }
  }

  grape::FinalizeMPIComm();
  return 0;
}
