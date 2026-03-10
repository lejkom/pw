// place your solution here
#include "../common/plant.h"
#include "../common/err.h"

#include <stdio.h>
#include <stdlib.h>
#include <stdbool.h>
#include <time.h>
#include <limits.h>
#include <pthread.h>

#define P() ASSERT_ZERO(pthread_mutex_lock(&mutex))
#define V() ASSERT_ZERO(pthread_mutex_unlock(&mutex))
#define WAIT(cond) ASSERT_ZERO(pthread_cond_wait((cond), &mutex))
#define SIGNAL(cond) ASSERT_ZERO(pthread_cond_signal((cond)))
#define SIGNALALL(cond) ASSERT_ZERO(pthread_cond_broadcast((cond)))
#define CHECK_ALLOC(ptr)			\
	if((ptr) == NULL){				\
        fatal("allocation failed");	\
    }


typedef struct w_desc w_desc;
typedef struct t_desc t_desc;
typedef struct s_desc s_desc;

struct w_desc{
	bool is_alive;
	worker_t* w;
	bool working;
	pthread_cond_t* cond;
	int work_data_i;
	int task_i;
};

struct t_desc{
	bool is_possible;
	bool is_completed;
	task_t* t;
	int i;
	int working;
	pthread_cond_t* cond;
	s_desc* stat_desc;
};

struct s_desc{
	int cap;
	bool occupied;
};


static int P;
static int S;
static int pending_collects = 0;
static int largest_stat = 0;
static bool destroy_initiated = false;
static bool shutdown = true;
static pthread_mutex_t mutex;
static pthread_cond_t manager_cond;
static pthread_t manager;
static pthread_t* threads;
static w_desc* workers;
static int workers_i = 0;
static t_desc* tasks;
static int tasks_i = 0;
static s_desc* stats;


void new_task(task_t* t){
	for(int i = 0; i < tasks_i; i++){
		if(tasks[i].t->id == t->id) return;
	}
		
	tasks_i++;
	tasks = realloc(tasks, sizeof(t_desc) * (size_t) tasks_i);
	CHECK_ALLOC(tasks);
	t_desc task_desc = {
		.is_possible = !(t->capacity > largest_stat || t->capacity > P),
		.is_completed = false,
		.t = t,
		.i = tasks_i - 1,
		.working = 0
	};
	tasks[tasks_i - 1] = task_desc;
	tasks[tasks_i - 1].cond = malloc(sizeof(pthread_cond_t));
	CHECK_ALLOC(tasks[tasks_i - 1].cond);
	ASSERT_ZERO(pthread_cond_init(tasks[tasks_i - 1].cond, NULL));
	return;
}

void* worker_main(void* data){
	w_desc* worker = data;
	while(true){
		P();
		while(!worker->working && !shutdown){
			WAIT(worker->cond);
		}
		if(shutdown){
			V();
			return NULL;
		}
		int ti = worker->task_i;
		task_t* t = tasks[ti].t;
		int i = worker->work_data_i;
		V();
		t->results[i] = worker->w->work(worker->w, t, i);
		P();
		worker->working = false;
		tasks[ti].working--;
		if(tasks[ti].working == 0){
			tasks[ti].is_completed = true;
			tasks[ti].stat_desc->occupied = false;
			SIGNALALL(tasks[ti].cond);
		}
		SIGNAL(&manager_cond);
		V();
	}
}

t_desc* find_smallest_task(time_t now){
	t_desc* min = NULL;
	for(int i = 0; i < tasks_i; i++){
		if(tasks[i].t->start > now || tasks[i].is_completed
		  || !tasks[i].is_possible || tasks[i].working) continue;
		if(min == NULL || tasks[i].t->capacity < min->t->capacity){
			min = &tasks[i];
		}
	}
	return min;
}

s_desc* find_smallest_station(int cap, time_t now){
	s_desc* min = NULL;
	for(int i = 0; i < S; i++){
		if(stats[i].occupied || stats[i].cap < cap) continue;
		if(min == NULL || stats[i].cap < min->cap){
			min = &stats[i];
		}
	}
	return min;
}

int count_free_workers(time_t now){
	int count = 0;
	for(int i = 0; i < P; i++){
		if(workers[i].is_alive && !workers[i].working
		  && workers[i].w->start <= now && now <= workers[i].w->end){
			count++;
		}
	}
	return count;
}

int count_possible_workers(time_t t){
	int possible_workers = P;
	for(int i = 0; i < workers_i; i++){
		if(workers[i].is_alive && workers[i].w->end < t)  possible_workers--;
	}
	return possible_workers;
}

time_t find_nearest_event(time_t now){
	time_t min = INT_MAX;
	for(int i = 0; i < workers_i; i++){
		if(now < workers[i].w->start && workers[i].w->start <= min) min = workers[i].w->start;
		if(now < workers[i].w->end && workers[i].w->end <= min) min = workers[i].w->end;
	}
	for(int i = 0; i < tasks_i; i++){
		if(tasks[i].working || tasks[i].is_completed || !tasks[i].is_possible) continue;
		if(now < tasks[i].t->start && tasks[i].t->start <= min) min = tasks[i].t->start;
	}
	return min;
}

void mark_impossible(time_t now){
	for(int i = 0; i < tasks_i; i++){
		if(tasks[i].working || tasks[i].is_completed || !tasks[i].is_possible) continue;
		int max_time = (now > tasks[i].t->start) ? now : tasks[i].t->start;
		if(count_possible_workers(max_time) < tasks[i].t->capacity){
			tasks[i].is_possible = false;
			SIGNALALL(tasks[i].cond);
		}
	}
}

void* manager_main(void* data){
	while(true){
		P();
		if(destroy_initiated && pending_collects == 0){
			shutdown = true;
			for(int i = 0; i < P; i++){
				SIGNAL(workers[i].cond);
			}
			V();
			for(int i = 0; i < P; i++){
				ASSERT_ZERO(pthread_join(threads[i], NULL));
			}
			return NULL;
		}
		time_t now = time(0);
		struct timespec ts;
		clock_gettime(CLOCK_REALTIME, &ts);
		// najpierw szukamy, czy mamy jakiś task do zrobienia
		t_desc* min_task = find_smallest_task(now);
		s_desc* min_stat = NULL;
		if(min_task != NULL) min_stat = find_smallest_station(min_task->t->capacity, now);
		if(min_task != NULL && min_stat != NULL && count_free_workers(now) >= min_task->t->capacity){
			int count = 0;
			for(int i = 0; i < P && count < min_task->t->capacity; i++){
				if(workers[i].is_alive && workers[i].w->start <= now && now <= workers[i].w->end && !workers[i].working){
					w_desc* worker = &workers[i];
					worker->working = true;
					worker->work_data_i = count;
					worker->task_i = min_task->i;
					count++;
					SIGNAL(worker->cond);
				}
			}
			min_task->working = count;
			min_task->stat_desc = min_stat;
			min_stat->occupied = true;
			mark_impossible(now);
		}else{
			mark_impossible(now);
			// jeśli nie ma nic do zrobienia now, to czekamy do następnego eventu jakiegoś
			time_t min_time = find_nearest_event(now);
			if(min_time != INT_MAX){
				ts.tv_sec += (min_time - now);
				pthread_cond_timedwait(&manager_cond, &mutex, &ts);
			}else{
				WAIT(&manager_cond);
			}
		}
		V();
	}
}

int init_plant(int* stations, int n_stations, int n_workers)
{
	if(!shutdown) return ERROR;
	P = n_workers;
	S = n_stations;
	threads = malloc((size_t) P * sizeof(pthread_t));
	workers = malloc((size_t) P * sizeof(w_desc));
	tasks = malloc((size_t) 1 * sizeof(t_desc));
	stats = malloc((size_t) S * sizeof(s_desc));
	CHECK_ALLOC(threads);
	CHECK_ALLOC(workers);
	CHECK_ALLOC(tasks);
	CHECK_ALLOC(stats);
	
	ASSERT_ZERO(pthread_mutex_init(&mutex, NULL));
	P();
	ASSERT_ZERO(pthread_cond_init(&manager_cond, NULL));
	ASSERT_ZERO(pthread_create(&manager, NULL, manager_main, NULL));
	
	for(int i = 0; i < P; i++){
		w_desc temp = {
			.is_alive = false,
			.w = NULL,
			.working = false,
			.work_data_i = -1,
			.task_i = -1
		};
		workers[i] = temp;
		workers[i].cond = malloc(sizeof(pthread_cond_t));
		CHECK_ALLOC(workers[i].cond);
		ASSERT_ZERO(pthread_cond_init(workers[i].cond, NULL));
		ASSERT_ZERO(pthread_create(&threads[i], NULL, worker_main, &workers[i]));
	}
	
	largest_stat = 0;
	for(int i = 0; i < S; i++){
		if(stations[i] > largest_stat) largest_stat = stations[i];
		s_desc temp = {
			.cap = stations[i],
			.occupied = false
		};
		stats[i] = temp;
	}
			
	shutdown = false;
	pending_collects = 0;
	destroy_initiated = false;
	workers_i = 0;
	tasks_i = 0;
	V();
    return PLANTOK;
	
}

int destroy_plant()
{
	P();
	if(shutdown || destroy_initiated){
		V();
		return ERROR;
	}
	destroy_initiated = true;
	SIGNAL(&manager_cond);
	V();
	ASSERT_ZERO(pthread_join(manager, NULL));
	P();
	for(int i = 0; i < P; i++){
		ASSERT_ZERO(pthread_cond_destroy(workers[i].cond));
		free(workers[i].cond);
	}
	for(int i = 0; i < tasks_i; i++){
		ASSERT_ZERO(pthread_cond_destroy(tasks[i].cond));
		free(tasks[i].cond);
	}
	free(workers);
	free(tasks);
	free(threads);
	free(stats);
	V();
    return PLANTOK;
}

int add_worker(worker_t* w)
{
	P();
	if(shutdown || destroy_initiated || w == NULL){
		V();
		return ERROR;
	}
	for(int i = 0; i < P; i++){
		if(workers[i].is_alive && workers[i].w->id == w->id){
			V();
			return PLANTOK;
		}
	}
	workers[workers_i].is_alive = true;
	workers[workers_i].w = w;
	workers_i++;
	SIGNAL(&manager_cond);
	V();
    return PLANTOK;
}

int add_task(task_t* t)
{
    P();
	if(shutdown || destroy_initiated || t == NULL){
		V();
		return ERROR;
	}
	new_task(t);
	SIGNAL(&manager_cond);
	V();
    return PLANTOK;
}

int collect_task(task_t* t)
{
    P();
	if(shutdown || destroy_initiated || t == NULL){
		V();
		return ERROR;
	}
	int task_i = -1;
	for(int i = 0; i < tasks_i; i++){
		if(tasks[i].t->id == t->id){
			task_i = i;
			break;
		}
	}
	if(task_i == -1 || !tasks[task_i].is_possible){
		V();
		return ERROR;
	}
	pending_collects++;
	while(!tasks[task_i].is_completed && tasks[task_i].is_possible){
		WAIT(tasks[task_i].cond);
	}
	pending_collects--;
	if(!tasks[task_i].is_possible){
		V();
		return ERROR;
	}
	V();
    return PLANTOK;
}