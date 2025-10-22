import grpc
import time
import threading
import task_pb2
import task_pb2_grpc

def run(agent_id):
    with grpc.insecure_channel('localhost:50051') as channel:
        stub = task_pb2_grpc.TaskDistributorStub(channel)

        while True:
            try:

                task = stub.GetTask(task_pb2.AgentRequest(agent_id=agent_id))

                if not task.task_id:
                    print(f"{agent_id}: No available tasks right now. Waiting...")
                    time.sleep(3)
                    continue

                print(f"{agent_id}: Received task {task.task_id} ({task.user_tier}, {task.processing_time}s)")
                time.sleep(task.processing_time)

                stub.ReportCompletion(
                    task_pb2.TaskResult(
                        agent_id=agent_id,
                        task_id=task.task_id,
                        status="completed"
                    )
                )
                print(f"{agent_id}: Completed task {task.task_id}")

            except grpc.RpcError as e:
                print(f"{agent_id}: gRPC error ({e.code()}) — retrying in 5s...")
                time.sleep(5)
            except KeyboardInterrupt:
                print(f"{agent_id}: Stopped by user.")
                break


def start_multiple_agents(agent_count):
    threads = []
    for i in range(agent_count):
        agent_id = f"agent_{i+1}"
        thread = threading.Thread(target=run, args=(agent_id,), daemon=True)
        thread.start()
        threads.append(thread)

    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        print("Shutting down all agents...")


if __name__ == "__main__":
    start_multiple_agents(agent_count=2)
