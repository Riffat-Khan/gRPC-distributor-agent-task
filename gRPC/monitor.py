import grpc
import time
import task_pb2
import task_pb2_grpc
import threading
import random


class TaskQueueNotifier:
    def __init__(self):
        self.tasks_updated_event = threading.Event()

    def set_task_updated(self):
        self.tasks_updated_event.set()

    def wait_for_task_update(self):
        self.tasks_updated_event.wait()
        self.tasks_updated_event.clear()


def list_all_tasks(notifier):
    with grpc.insecure_channel('localhost:50051') as channel:
        stub = task_pb2_grpc.TaskDistributorStub(channel)

        while True:
            notifier.wait_for_task_update()

            try:
                response = stub.ListTasks(task_pb2.Empty())

                if not response.tasks:
                    print("No tasks currently in the queue.")
                else:
                    print("\nCurrent tasks in queue (in priority order):")
                    print("-" * 70)
                    for t in response.tasks:
                        try:
                            print(
                                f"Task ID: {t.task_id:<5} | "
                                f"Tier: {t.user_tier:<5} | "
                                f"Proc Time: {t.processing_time:<3}s | "
                                f"Enqueued: {t.enqueue_time}"
                            )
                        except Exception as ex:
                            print(f"Error displaying task: {ex}")
                    print("-" * 70)
            except grpc.RpcError as e:
                print(f"Error calling ListTasks: {e.details()}")



if __name__ == "__main__":
    notifier = TaskQueueNotifier()

    monitor_thread = threading.Thread(target=list_all_tasks, args=(notifier,), daemon=True)
    monitor_thread.start()

    while True:
        time.sleep(random.randint(3, 6))
        notifier.set_task_updated()
