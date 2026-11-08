/* Exact framed I/O: EOF and EINTR must not spin or masquerade as a frame. */
#include <sys/types.h>
#include <sys/socket.h>
#include <unistd.h>
#include <stdlib.h>
#include <errno.h>
#include <limits.h>
#include "main.h"

void send_bytes(int fd,const char *data,int bytes) {
    int offset=0;
    while(offset<bytes) {
        ssize_t n=send(fd,data+offset,bytes-offset,MSG_NOSIGNAL);
        if(n<0 && errno==EINTR)continue;
        if(n<=0)return;
        offset+=(int)n;
    }
}
int recv_bytes(int fd,char *data,int bytes) {
    int offset=0;
    if(bytes<0){errno=EINVAL;return -1;}
    while(offset<bytes) {
        ssize_t n=recv(fd,data+offset,bytes-offset,0);
        if(n<0 && errno==EINTR)continue;
        if(n<=0)return offset? -1:(int)n;
        offset+=(int)n;
    }
    return offset;
}
void send_msg(int fd,const struct Msg *m){send_bytes(fd,(const char*)m,sizeof(*m));}
int recv_msg(int fd,struct Msg *m){return recv_bytes(fd,(char*)m,sizeof(*m));}
void send_ints(int fd,const int *data,int num) {
    send_bytes(fd,(const char*)&num,sizeof(num));
    if(num>0)send_bytes(fd,(const char*)data,num*sizeof(int));
}
int *recv_ints(int fd,int *num) {
    if(recv_bytes(fd,(char*)num,sizeof(*num))!=sizeof(*num)||*num<0||*num>1000000) {
        *num=0;errno=EPROTO;return NULL;
    }
    if(!*num)return NULL;
    int *data=malloc(*num*sizeof(int));
    if(!data || recv_bytes(fd,(char*)data,*num*sizeof(int))!=*num*sizeof(int)) {
        free(data);*num=0;errno=EPROTO;return NULL;
    }
    return data;
}
