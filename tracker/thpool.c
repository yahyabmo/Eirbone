#include "thpool.h"
#include "common.h"

#include <pthread.h>
#include <stdlib.h>

typedef struct thpool_task {
  void (*func)(void *);
  void *arg;
  struct thpool_task *next;
} thpool_task_t;

struct thpool {

  // pool thread
  pthread_t *threads;
  int n_threads;

  // chaine tasks ou requete
  thpool_task_t *head;
  thpool_task_t *tail;

  // queued pour nombre task, et working pour thread, stop indique
  size_t queued;
  size_t working;
  int stop;

  pthread_mutex_t mutex;
  pthread_cond_t not_empty;
  pthread_cond_t all_done;
};

static void queue_push_locked(thpool_t *pool, thpool_task_t *task) {
  task->next = NULL;

  if (pool->tail != NULL) {
    pool->tail->next = task;
  } else {
    // premier fois donc vide
    pool->head = task;
  }

  pool->tail = task;
  pool->queued++;

#ifdef DEBUG
  LOG(GREEN "[thpool]" RESET " queue_push_locked " YELLOW "queued=%zu" RESET "\n", pool->queued);
#endif
}

static thpool_task_t *queue_pop_locked(thpool_t *pool) {
  thpool_task_t *task = pool->head;

  if (task == NULL) {
    return NULL;
  }

  pool->head = task->next;
  if (pool->head == NULL) {
    pool->tail = NULL;
  }

  pool->queued--;

#ifdef DEBUG
  LOG(GREEN "[thpool]" RESET " queue_pop_locked " YELLOW "queued=%zu" RESET "\n", pool->queued);
#endif

  return task;
}


static void *thread_loop(void *arg) {
  thpool_t *pool = (thpool_t *)arg;

  for (;;) {
#ifdef DEBUG
    LOG(GREEN "[thpool]" RESET " thread waiting for work\n");
#endif

    pthread_mutex_lock(&pool->mutex);

    // rien a faire
    while (!pool->stop && pool->queued == 0) {
      // attend signal de pool->not_empty et libere
      pthread_cond_wait(&pool->not_empty, &pool->mutex);
    }

    // pool est marque comme arrete
    if (pool->stop && pool->queued == 0) {
#ifdef DEBUG
      LOG(GREEN "[thpool]" RESET " thread_loop stop signal received, exiting\n");
#endif
      pthread_mutex_unlock(&pool->mutex);
      break;
    }

    // on recupere requet
    thpool_task_t *task = queue_pop_locked(pool);
    pool->working++;

#ifdef DEBUG
    LOG(GREEN "[thpool]" RESET " thread picked up task " YELLOW "working=%zu" RESET "\n", pool->working);
#endif

    pthread_mutex_unlock(&pool->mutex);

    // execute task
    if (task != NULL) {
      task->func(task->arg);
      free(task);
    }

    pthread_mutex_lock(&pool->mutex);

    pool->working--;

#ifdef DEBUG
    LOG(GREEN "[thpool]" RESET " thread task done " YELLOW "working=%zu" RESET " " YELLOW "queued=%zu" RESET "\n", pool->working, pool->queued);
#endif

    
    if (pool->stop && pool->queued == 0 && pool->working == 0) {
      pthread_cond_broadcast(&pool->all_done);
    }

    pthread_mutex_unlock(&pool->mutex);
  }

  return NULL;
}

thpool_t *thpool_create(int n_threads) {
  if (n_threads <= 0) {
    return NULL;
  }

  thpool_t *pool = malloc(sizeof(*pool));
  if (pool == NULL) {
    LOG(RED "[thpool]" RESET " thpool_create malloc failed\n");
    return NULL;
  }

  pool->n_threads = n_threads;
  pool->head = NULL;
  pool->tail = NULL;
  pool->queued = 0;
  pool->working = 0;
  pool->stop = 0;

  // initialise les mutex
  if (pthread_mutex_init(&pool->mutex, NULL) != 0 ||
      pthread_cond_init(&pool->not_empty, NULL) != 0 ||
      pthread_cond_init(&pool->all_done, NULL) != 0) {
    LOG(RED "[thpool]" RESET " thpool_create mutex/cond init failed\n");
    free(pool);
    return NULL;
  }

  pool->threads = malloc((size_t)n_threads * sizeof(pthread_t));
  if (pool->threads == NULL) {
    LOG(RED "[thpool]" RESET " thpool_create threads malloc failed\n");
    pthread_mutex_destroy(&pool->mutex);
    pthread_cond_destroy(&pool->not_empty);
    pthread_cond_destroy(&pool->all_done);
    free(pool);
    return NULL;
  }

  // creation des threads pthread_create
  for (int i = 0; i < n_threads; i++) {
    if (pthread_create(&pool->threads[i], NULL, thread_loop, pool) != 0) {
      // cas erreur on free les autres
      LOG(RED "[thpool]" RESET " thpool_create pthread_create failed " YELLOW "thread=%d" RESET "\n", i);

      pthread_mutex_lock(&pool->mutex);
      pool->stop = 1;
      pthread_cond_broadcast(&pool->not_empty);
      pthread_mutex_unlock(&pool->mutex);

      for (int j = 0; j < i; j++) {
        pthread_join(pool->threads[j], NULL);
      }

      free(pool->threads);
      pthread_mutex_destroy(&pool->mutex);
      pthread_cond_destroy(&pool->not_empty);
      pthread_cond_destroy(&pool->all_done);
      free(pool);
      return NULL;
    }

  }

  LOG(GREEN "[thpool]" RESET " created pool " YELLOW "n_threads=%d" RESET " " YELLOW "pool=%p" RESET "\n", n_threads, (void *)pool);

  return pool;
}

// on cree une task, thpool_task_t et on le submit au pool
int thpool_submit(thpool_t *pool, void (*func)(void *), void *arg) {
  if (pool == NULL || func == NULL) {
    return -1;
  }

  
  thpool_task_t *task = malloc(sizeof(*task));
  if (task == NULL) {
    LOG(RED "[thpool]" RESET " thpool_submit malloc task failed\n");
    return -1;
  }

  task->func = func;
  task->arg = arg;
  task->next = NULL;

  pthread_mutex_lock(&pool->mutex);

  if (pool->stop) {
    LOG(RED "[thpool]" RESET " thpool_submit rejected pool is stopping\n");
    pthread_mutex_unlock(&pool->mutex);
    free(task);
    return -1;
  }

  queue_push_locked(pool, task);
  pthread_cond_signal(&pool->not_empty);

#ifdef DEBUG
  LOG(GREEN "[thpool]" RESET " thpool_submit task enqueued " YELLOW "queued=%zu" RESET "\n", pool->queued);
#endif

  pthread_mutex_unlock(&pool->mutex);
  return 0;
}

// destroy the pool :(
void thpool_destroy(thpool_t *pool) {
  if (pool == NULL) {
    return;
  }

  LOG(GREEN "[thpool]" RESET " thpool_destroy begin " YELLOW "pool=%p" RESET "\n", (void *)pool);

  pthread_mutex_lock(&pool->mutex);
  pool->stop = 1;
  pthread_cond_broadcast(&pool->not_empty);

  while (pool->queued > 0 || pool->working > 0) {
#ifdef DEBUG
    LOG(GREEN "[thpool]" RESET " thpool_destroy waiting " YELLOW "queued=%zu" RESET " " YELLOW "working=%zu" RESET "\n", pool->queued, pool->working);
#endif
    pthread_cond_wait(&pool->all_done, &pool->mutex);
  }

  pthread_mutex_unlock(&pool->mutex);

  // joins les threads
  for (int i = 0; i < pool->n_threads; i++) {
    pthread_join(pool->threads[i], NULL);

#ifdef DEBUG
    LOG(GREEN "[thpool]" RESET " thpool_destroy joined thread " YELLOW "%d" RESET "\n", i);
#endif
  }

  // les task non traiter
  thpool_task_t *task = pool->head;
  while (task != NULL) {
    thpool_task_t *next = task->next;
    free(task);
    task = next;
  }

  free(pool->threads);
  pthread_mutex_destroy(&pool->mutex);
  pthread_cond_destroy(&pool->not_empty);
  pthread_cond_destroy(&pool->all_done);
  free(pool);

  LOG(GREEN "[thpool]" RESET " thpool_destroy complete\n");
}
