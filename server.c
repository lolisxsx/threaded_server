/* TCP-сервер: поток на соединение, общий счётчик сообщений под мьютексом. */
#define _POSIX_C_SOURCE 200809L
#include <arpa/inet.h>
#include <errno.h>
#include <poll.h>
#include <pthread.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>

#define MAX_CLIENTS 64
#define LINE_MAX_LEN 1024

typedef enum { SLOT_FREE, SLOT_ACTIVE, SLOT_DONE } slot_state;

typedef struct {
    pthread_t thread;
    int fd;
    int id;
    slot_state state;
} client_slot;

/* lock защищает counter и поля fd/state всех слотов */
static pthread_mutex_t lock = PTHREAD_MUTEX_INITIALIZER;
static unsigned long counter = 0;
static client_slot slots[MAX_CLIENTS];
static int stop_pipe[2];

/* В обработчике сигнала только async-signal-safe вызовы */
static void on_signal(int sig)
{
    (void)sig;
    int saved = errno;
    ssize_t n = write(stop_pipe[1], "x", 1);
    (void)n;
    errno = saved;
}

static int send_all(int fd, const char *buf, size_t len)
{
    while (len > 0) {
        ssize_t n = send(fd, buf, len, MSG_NOSIGNAL);
        if (n < 0) {
            if (errno == EINTR) continue;
            return -1;
        }
        buf += n;
        len -= (size_t)n;
    }
    return 0;
}

static int handle_line(int fd, int id, const char *line)
{
    pthread_mutex_lock(&lock);
    unsigned long number = ++counter;
    pthread_mutex_unlock(&lock);

    /* Ввод-вывод выполняется вне критической секции */
    char reply[LINE_MAX_LEN + 64];
    int len = snprintf(reply, sizeof reply, "#%lu: %s\n", number, line);
    printf("[клиент %d] сообщение #%lu: %s\n", id, number, line);
    return send_all(fd, reply, (size_t)len);
}

static void *serve(void *arg)
{
    client_slot *slot = arg;
    int fd = slot->fd, id = slot->id;
    char line[LINE_MAX_LEN];
    char chunk[512];
    size_t used = 0;
    int alive = 1;

    printf("[клиент %d] подключился\n", id);
    while (alive) {
        ssize_t n = recv(fd, chunk, sizeof chunk, 0);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) break;

        /* TCP — поток байтов: собираем строки по символу '\n' */
        for (ssize_t i = 0; i < n && alive; i++) {
            if (chunk[i] == '\n') {
                line[used] = '\0';
                used = 0;
                if (handle_line(fd, id, line) < 0) alive = 0;
            } else if (used < sizeof line - 1) {
                line[used++] = chunk[i];   /* лишнее в длинной строке отбрасываем */
            }
        }
    }
    printf("[клиент %d] отключился\n", id);

    /* close под мьютексом: иначе main может вызвать shutdown()
       для уже переиспользованного номера дескриптора */
    pthread_mutex_lock(&lock);
    close(fd);
    slot->fd = -1;
    slot->state = SLOT_DONE;
    pthread_mutex_unlock(&lock);
    return NULL;
}

/* Присоединяет завершившиеся потоки. Вызывается только из main. */
static void reap(int all)
{
    for (int i = 0; i < MAX_CLIENTS; i++) {
        pthread_mutex_lock(&lock);
        slot_state state = slots[i].state;
        pthread_mutex_unlock(&lock);

        if (state == SLOT_DONE || (all && state == SLOT_ACTIVE)) {
            pthread_join(slots[i].thread, NULL);
            pthread_mutex_lock(&lock);
            slots[i].state = SLOT_FREE;
            pthread_mutex_unlock(&lock);
        }
    }
}

static void start_client(int fd, int id)
{
    reap(0);
    /* чтобы клиент, не читающий ответы, не мешал остановке */
    struct timeval tv = { .tv_sec = 5 };
    setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof tv);

    for (int i = 0; i < MAX_CLIENTS; i++) {
        pthread_mutex_lock(&lock);
        int is_free = slots[i].state == SLOT_FREE;
        if (is_free) {
            slots[i].fd = fd;
            slots[i].id = id;
            slots[i].state = SLOT_ACTIVE;
        }
        pthread_mutex_unlock(&lock);
        if (!is_free) continue;

        int err = pthread_create(&slots[i].thread, NULL, serve, &slots[i]);
        if (err != 0) {
            fprintf(stderr, "pthread_create: %s\n", strerror(err));
            pthread_mutex_lock(&lock);
            slots[i].state = SLOT_FREE;
            pthread_mutex_unlock(&lock);
            close(fd);
        }
        return;
    }
    send_all(fd, "server busy\n", 12);
    close(fd);
}

int main(int argc, char **argv)
{
    int port = argc > 1 ? atoi(argv[1]) : 5555;
    if (port <= 0 || port > 65535) {
        fprintf(stderr, "Использование: %s [порт]\n", argv[0]);
        return 1;
    }
    setvbuf(stdout, NULL, _IOLBF, 0);

    if (pipe(stop_pipe) < 0) { perror("pipe"); return 1; }
    struct sigaction sa = { .sa_handler = on_signal };
    sigemptyset(&sa.sa_mask);
    sigaction(SIGINT, &sa, NULL);
    sigaction(SIGTERM, &sa, NULL);

    int status = 1;
    int listener = socket(AF_INET, SOCK_STREAM, 0);
    if (listener < 0) { perror("socket"); goto out_pipe; }

    int yes = 1;
    setsockopt(listener, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof yes);
    struct sockaddr_in addr = {
        .sin_family = AF_INET,
        .sin_port = htons((unsigned short)port),
        .sin_addr.s_addr = htonl(INADDR_LOOPBACK),
    };
    if (bind(listener, (struct sockaddr *)&addr, sizeof addr) < 0) { perror("bind"); goto out; }
    if (listen(listener, 16) < 0) { perror("listen"); goto out; }
    printf("Сервер слушает 127.0.0.1:%d (Ctrl+C — остановка)\n", port);

    struct pollfd fds[2] = {
        { .fd = listener, .events = POLLIN },
        { .fd = stop_pipe[0], .events = POLLIN },
    };
    int next_id = 1;
    for (;;) {
        if (poll(fds, 2, -1) < 0) {
            if (errno == EINTR) continue;
            perror("poll");
            break;
        }
        if (fds[1].revents) { status = 0; break; }
        if (fds[0].revents & POLLIN) {
            int fd = accept(listener, NULL, NULL);
            if (fd < 0) { perror("accept"); continue; }
            start_client(fd, next_id++);
        }
    }
    printf("Остановка: новые соединения не принимаются\n");

out:
    close(listener);
    /* будим потоки, заблокированные в recv() */
    pthread_mutex_lock(&lock);
    for (int i = 0; i < MAX_CLIENTS; i++)
        if (slots[i].state == SLOT_ACTIVE && slots[i].fd >= 0)
            shutdown(slots[i].fd, SHUT_RDWR);
    pthread_mutex_unlock(&lock);
    reap(1);
    printf("Все потоки завершены. Обработано сообщений: %lu\n", counter);
out_pipe:
    close(stop_pipe[0]);
    close(stop_pipe[1]);
    pthread_mutex_destroy(&lock);
    return status;
}
