import grpc
import time
import heapq
import threading
import random
from concurrent import futures
from monitor import TaskQueueNotifier
import task_pb2
import task_pb2_grpc


class PriorityTaskQueue:
    def __init__(self, notifer):
        self.paid_queue = []
        self.free_queue = []
        self.protected_free_queue = []
        self.lock = threading.Lock()
        self.notifier = notifer
        self.max_expected_time = 10
        self.max_wait_threshold = 100


    def add_task(self, task):

        with self.lock:
            priority = self._calculate_priority(task)
            if task.user_tier == "paid":
                heapq.heappush(self.paid_queue, (priority, task.enqueue_time, task))
            else:
                heapq.heappush(self.free_queue, (priority, task.enqueue_time, task))

            self._reorder_queue()
            self.notifier.set_task_updated()


    def _calculate_priority(self, task):

        now = int(time.time())
        waiting_time = now - task.enqueue_time

        if waiting_time > self.max_wait_threshold:
            if task.user_tier == "free":
                heapq.heappush(self.protected_free_queue, (1.0, task.enqueue_time, task))
                print(f"[Distributor] Task {task.task_id} added to protected queue due to waiting too long.")
                return  

        if task.user_tier == "paid":
            tier_weight = 0
        else:
            decay = min(waiting_time / self.max_wait_threshold, 0.8)
            tier_weight = 1 - decay

        processing_weight = task.processing_time / self.max_expected_time

        age_weight = - min((waiting_time / self.max_wait_threshold) ** 1.5, 1.0)

        return tier_weight + processing_weight + age_weight

    
    def _reorder_queue(self):
        heapq.heapify(self.paid_queue)
        heapq.heapify(self.free_queue)


    def get_next_task(self):

        with self.lock:
            if self.paid_queue:
                self.notifier.set_task_updated()
                _, _, task = heapq.heappop(self.paid_queue)

                return task
            
            if self.free_queue and self.protected_free_queue:

                free_task = heapq.heappop(self.free_queue)
                starved_task = heapq.heappop(self.protected_free_queue)

                heapq.heappush(self.free_queue, free_task)
                heapq.heappush(self.protected_free_queue, starved_task)
                return free_task[2]
            
            elif self.free_queue:
                _, _, task = heapq.heappop(self.free_queue)
                return task
            elif self.protected_free_queue:
                _, _, task = heapq.heappop(self.protected_free_queue)
                return task

            return None
        

    def get_all_tasks(self):

        with self.lock:
            all_tasks = []
            all_tasks.extend([task for _, _, task in sorted(self.paid_queue, key=lambda x: x[0])])
            all_tasks.extend([task for _, _, task in sorted(self.free_queue, key=lambda x: x[0])])

            return all_tasks


class TaskDistributorServicer(task_pb2_grpc.TaskDistributorServicer):
    def __init__(self, notifer):
        self.task_queue = PriorityTaskQueue(notifer)
        self.running = True
        self.task_id = 1
        self.max_tasks = 500

        threading.Thread(target=self._generate_tasks, daemon=True).start()


    def _generate_tasks(self):
        while self.task_id <= self.max_tasks:
            num_tasks_to_generate = random.choice([10, 5])

            for _ in range(num_tasks_to_generate):
                time.sleep(random.randint(1, 3))

                user_tier = random.choice(["paid", "free"])
                processing_time = random.randint(2, 8)
                enqueue_time = int(time.time())

                new_task = task_pb2.Task(
                    task_id=str(self.task_id),
                    user_tier=user_tier,
                    processing_time=processing_time,
                    enqueue_time=enqueue_time,
                )
                self.task_queue.add_task(new_task)
                print(
                    f"[Distributor] Added Task {self.task_id:02d} | "
                    f"Tier={user_tier:<5} | Time={processing_time:2d}s | "
                    f"Enqueued={enqueue_time}"
                )
                self.task_id += 1

            print(f"[Distributor] Generated {num_tasks_to_generate} tasks.")
        
        print("[Distributor] Finished generating all tasks.")



    def GetTask(self, request, context):

        task = self.task_queue.get_next_task()
        if task:
            print(
                f"[Distributor] Assigned Task {task.task_id} "
                f"({task.user_tier}, {task.processing_time}s) → {request.agent_id}"
            )
            return task
        else:
            return task_pb2.Task()
        

    def ReportCompletion(self, request, context):

        print(f"[Distributor] ✅ Agent {request.agent_id} completed Task {request.task_id}")
        return task_pb2.Ack(message=f"Task {request.task_id} acknowledged.")


    def ListTasks(self, request, context):
        try:
            all_tasks = self.task_queue.get_all_tasks()
            return task_pb2.TaskList(tasks=all_tasks)
        except Exception as e:
            print("Error in ListTasks:", e)
            context.set_details(str(e))
            context.set_code(grpc.StatusCode.INTERNAL)
            return task_pb2.TaskList(tasks=[])



def serve():
    notifer = TaskQueueNotifier()
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    task_pb2_grpc.add_TaskDistributorServicer_to_server(TaskDistributorServicer(notifer), server)
    server.add_insecure_port('[::]:50051')
    print("[Distributor] gRPC server running on port 50051...")
    server.start()
    server.wait_for_termination()



if __name__ == "__main__":
    serve()
