#include "thpool.h"
#include <pthread.h>
#include <stdlib.h>
#include "peers.h"

typedef struct thpool_task {
  void (*func)(void *);
  void *arg;
  struct thpool_task *next;
} thpool_task_t;

struct thpool {
  pthread_t *threads;
  int n_threads;

  thpool_task_t *head;
  thpool_task_t *tail;

  size_t queued;
  size_t working;
  int stop;

  pthread_mutex_t mutex;
  pthread_cond_t not_empty;
  pthread_cond_t all_done;
};

static void queue_push_locked(thpool_t *pool, thpool_task_t *t) {
  t->next = NULL;

  if (pool->tail) {
    pool->tail->next = t;
  } else {
    pool->head = t;
  }

  pool->tail = t;
  pool->queued++;
#ifdef DEBUG
  LOG(GREEN "[thpool]" RESET " queue_push_locked " YELLOW "queued=%zu" RESET "\n", pool->queued);
#endif    
}

static thpool_task_t *queue_pop_locked(thpool_t *pool) {
  thpool_task_t *t = pool->head;
  if (!t) return NULL;

  pool->head = t->next;
  if (!pool->head) pool->tail = NULL;
  pool->queued--;
#ifdef DEBUG
  LOG(GREEN "[thpool]" RESET " queue_pop_locked " YELLOW "queued=%zu" RESET "\n", pool->queued);
#endif
  return t;
}

static void *thread_loop(void *arg) {
  thpool_t *pool = (thpool_t *)arg;

  for (;;) {
#ifdef DEBUG
    LOG(GREEN "[thpool]" RESET " thread waiting for work\n");
#endif
    pthread_mutex_lock(&pool->mutex);

    while (!pool->stop && pool->queued == 0) {
      pthread_cond_wait(&pool->not_empty, &pool->mutex);
    }

    if (pool->stop && pool->queued == 0) {
#ifdef DEBUG
      LOG(GREEN "[thpool]" RESET " thread_loop stop signal received, exiting\n");
#endif
      pthread_mutex_unlock(&pool->mutex);
      break;
    }

    thpool_task_t *t = queue_pop_locked(pool);
    pool->working++;
#ifdef DEBUG
    LOG(GREEN "[thpool]" RESET " thread picked up task " YELLOW "working=%zu" RESET "\n", pool->working);
#endif
    pthread_mutex_unlock(&pool->mutex);

    if (t) {
      t->func(t->arg);
      free(t);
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
  if (n_threads <= 0) return NULL;

  thpool_t *pool = calloc(1, sizeof(*pool));
  if (!pool) {
    LOG(RED "[thpool]" RESET " thpool_create calloc failed\n");
    return NULL;
  }

  pool->n_threads = n_threads;
  pool->head = NULL;
  pool->tail = NULL;
  pool->queued = 0;
  pool->working = 0;
  pool->stop = 0;

  if (pthread_mutex_init(&pool->mutex, NULL) != 0 ||
      pthread_cond_init(&pool->not_empty, NULL) != 0 ||
      pthread_cond_init(&pool->all_done, NULL) != 0) {
    LOG(RED "[thpool]" RESET " thpool_create mutex/cond init failed\n");
    free(pool);
    return NULL;
  }

  pool->threads = malloc((size_t)n_threads * sizeof(pthread_t));
  if (!pool->threads) {
    LOG(RED "[thpool]" RESET " thpool_create threads malloc failed\n");
    pthread_mutex_destroy(&pool->mutex);
    pthread_cond_destroy(&pool->not_empty);
    pthread_cond_destroy(&pool->all_done);
    free(pool);
    return NULL;
  }

  for (int i = 0; i < n_threads; i++) {
    if (pthread_create(&pool->threads[i], NULL, thread_loop, pool) != 0) {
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
#ifdef DEBUG
    LOG(GREEN "[thpool]" RESET " thpool_create spawned thread " YELLOW "%d" RESET "\n", i);
#endif
  }
  LOG(GREEN "[thpool]" RESET " created pool " YELLOW "n_threads=%d" RESET " " YELLOW "pool=%p" RESET "\n", n_threads, (void *)pool);

  return pool;
}

int thpool_submit(thpool_t *pool, void (*func)(void *), void *arg) {
  if (!pool || !func) return -1;

  thpool_task_t *t = malloc(sizeof(*t));
  if (!t) {
    LOG(RED "[thpool]" RESET " thpool_submit malloc task failed\n");
    return -1;
  }

  t->func = func;
  t->arg = arg;
  t->next = NULL;

  pthread_mutex_lock(&pool->mutex);

  if (pool->stop) {
    LOG(RED "[thpool]" RESET " thpool_submit rejected pool is stopping\n");
    pthread_mutex_unlock(&pool->mutex);
    free(t);
    return -1;
  }

  queue_push_locked(pool, t);
  pthread_cond_signal(&pool->not_empty);
#ifdef DEBUG
  LOG(GREEN "[thpool]" RESET " thpool_submit task enqueued " YELLOW "queued=%zu" RESET "\n", pool->queued);
#endif
  pthread_mutex_unlock(&pool->mutex);
  return 0;
}

void thpool_destroy(thpool_t *pool) {
  if (!pool) return;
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

  for (int i = 0; i < pool->n_threads; i++) {
    pthread_join(pool->threads[i], NULL);
#ifdef DEBUG
    LOG(GREEN "[thpool]" RESET " thpool_destroy joined thread " YELLOW "%d" RESET "\n", i);
#endif
  }

  thpool_task_t *t = pool->head;
  while (t) {
    thpool_task_t *next = t->next;
    free(t);
    t = next;
  }

  free(pool->threads);
  pthread_mutex_destroy(&pool->mutex);
  pthread_cond_destroy(&pool->not_empty);
  pthread_cond_destroy(&pool->all_done);
  free(pool);
  LOG(GREEN "[thpool]" RESET " thpool_destroy complete\n");
}
