#ifndef THPOOL_H
#define THPOOL_H

typedef struct thpool thpool_t;

thpool_t *thpool_create(int n_threads);
int thpool_submit(thpool_t *pool, void (*func)(void *), void *arg);
void thpool_destroy(thpool_t *pool);

#endif
