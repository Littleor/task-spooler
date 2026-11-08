/* Private same-build snapshots. Surviving clients retain argv/cwd/environment.
 * Restored jobs cannot run until their original client authenticates again. */
#include <stdint.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <errno.h>
int state_enabled(void) { return getenv("TS_STATE_PATH") && *getenv("TS_STATE_PATH"); }
const char *job_token(int id) { struct Job *p=get_job(id); return p?p->recovery_token:""; }
int job_state(int id) { struct Job *p=get_job(id); return p?p->state:-1; }
int job_attach(int id, const char *token) {
    struct Job *p=get_job(id);
    if (!p || strcmp(token,p->recovery_token) || p->attached) return 0;
    p->attached=1; return 1;
}
void job_detach(int id) { struct Job *p=get_job(id); if(p) p->attached=0; }
static void io_write(FILE *f, const void *p, size_t n) {
    if (n && fwrite(p,1,n,f)!=n) error("Cannot write durable queue state");
}
static void io_read(FILE *f, void *p, size_t n) {
    if (n && fread(p,1,n,f)!=n) error("Truncated queue state; refusing to reset queue");
}

static uint64_t state_checksum(FILE *f,long n) {
    uint64_t h=1469598103934665603ULL;unsigned char buf[8192];
    if(fseek(f,0,SEEK_SET))error("Cannot seek state");
    while(n>0){size_t count=n<(long)sizeof(buf)?n:sizeof(buf);io_read(f,buf,count);
      for(size_t i=0;i<count;i++){h^=buf[i];h*=1099511628211ULL;}n-=count;}
    return h;
}

static void put_string(FILE *f,const char *s) {
    uint32_t n=s?strlen(s)+1:0;io_write(f,&n,sizeof(n));io_write(f,s,n);
}
static char *get_string(FILE *f) {
    uint32_t n;io_read(f,&n,sizeof(n));if(n>16*1024*1024)error("Invalid state string size");
    if(!n)return NULL;char *s=malloc(n);if(!s)error("State allocation failed");
    io_read(f,s,n);if(s[n-1])error("Invalid state string");return s;
}
static void put_jobs(FILE *f,struct Job *p) {
    int n=0;for(struct Job *j=p;j;j=j->next)n++;io_write(f,&n,sizeof(n));
    for(;p;p=p->next) {
        struct Job j=*p;j.next=NULL;j.command=NULL;j.label=NULL;j.output_filename=NULL;
        j.depend_on=NULL;j.notify_errorlevel_to=NULL;j.gpu_ids=NULL;j.allowed_gpu_ids=NULL;j.info.ptr=NULL;j.attached=0;
        io_write(f,&j,sizeof(j));put_string(f,p->command);put_string(f,p->label);put_string(f,p->output_filename);put_string(f,p->info.ptr);
        io_write(f,p->depend_on,p->depend_on_size*sizeof(int));
        io_write(f,p->notify_errorlevel_to,p->notify_errorlevel_to_size*sizeof(int));
        io_write(f,p->gpu_ids,p->num_gpus*sizeof(int));
        io_write(f,p->allowed_gpu_ids,p->num_allowed_gpus*sizeof(int));
    }
}
static int *get_array(FILE *f,int n) {
    if(n<0||n>1000000)error("Invalid state vector size");
    if(!n)return NULL;int *p=malloc(n*sizeof(int));if(!p)error("State allocation failed");io_read(f,p,n*sizeof(int));return p;
}
static struct Job *get_jobs(FILE *f) {
    int n;io_read(f,&n,sizeof(n));if(n<0||n>1000000)error("Invalid state job count");
    struct Job *head=NULL,**tail=&head;
    while(n--) {
        struct Job *p=calloc(1,sizeof(*p));if(!p)error("State allocation failed");io_read(f,p,sizeof(*p));
        if(p->state<QUEUED||p->state>HOLDING_CLIENT||p->jobid<0||p->num_slots<1)error("Invalid saved job");
        p->next=NULL;p->attached=0;p->command=get_string(f);p->label=get_string(f);p->output_filename=get_string(f);p->info.ptr=get_string(f);
        p->info.nchars=p->info.ptr?strlen(p->info.ptr):0;p->info.allocchars=p->info.ptr?p->info.nchars+1:0;
        p->depend_on=get_array(f,p->depend_on_size);p->notify_errorlevel_to=get_array(f,p->notify_errorlevel_to_size);p->gpu_ids=get_array(f,p->num_gpus);p->allowed_gpu_ids=get_array(f,p->num_allowed_gpus);
        *tail=p;tail=&p->next;
    }return head;
}
void state_save(void) {
    if(!state_enabled())return;
    const char *path=getenv("TS_STATE_PATH");char *tmp=malloc(strlen(path)+40);sprintf(tmp,"%s.tmp.%d",path,getpid());
    int fd=open(tmp,O_RDWR|O_CREAT|O_TRUNC|O_NOFOLLOW,0600);if(fd<0)error("Cannot open queue snapshot");
    FILE *f=fdopen(fd,"w+b");if(!f)error("Cannot open snapshot stream");
    uint32_t header[]={0x54534451,PROTOCOL_VERSION,sizeof(struct Job)};
    io_write(f,header,sizeof(header));char *queue;create_socket_path(&queue);put_string(f,queue);free(queue);io_write(f,&jobids,sizeof(jobids));io_write(f,&max_slots,sizeof(max_slots));io_write(f,&last_errorlevel,sizeof(last_errorlevel));io_write(f,&last_finished_jobid,sizeof(last_finished_jobid));put_string(f,logdir);
#ifndef CPU
    int percentage=getFreePercentage();
#else
    int percentage=0;
#endif
    io_write(f,&percentage,sizeof(percentage));
    extern char **environ;int n=0;for(char **e=environ;*e;e++)n++;io_write(f,&n,sizeof(n));for(char **e=environ;*e;e++)put_string(f,*e);
    put_jobs(f,firstjob);put_jobs(f,first_finished_job);
    uint32_t end=0x454e4451;io_write(f,&end,sizeof(end));
    if(fflush(f))error("Cannot flush state");long length=ftell(f);uint64_t checksum=state_checksum(f,length);io_write(f,&checksum,sizeof(checksum));
    if(fflush(f)||fsync(fd)||fclose(f)||rename(tmp,path))error("Cannot commit queue snapshot");
    char *dir=strdup(path),*slash=strrchr(dir,'/');if(slash)*slash=0;else strcpy(dir,".");
    int dfd=open(*dir?dir:"/",O_RDONLY|O_DIRECTORY);if(dfd<0||fsync(dfd))error("Cannot sync state directory");close(dfd);free(dir);free(tmp);
}
void state_load(void) {
    if(!state_enabled())return;
    int fd=open(getenv("TS_STATE_PATH"),O_RDONLY|O_NOFOLLOW);
    if(fd<0){
        if(errno==ENOENT){
            const char *start=getenv("TS_JOBID_START");
            if(start){char *end;long value=strtol(start,&end,10);
                if(*end||value<0||value>2147483646L)error("Invalid TS_JOBID_START");
                jobids=(int)value;}
            return;
        }error("Cannot read queue snapshot");
    }
    struct stat st;if(fstat(fd,&st)||st.st_uid!=getuid()||(st.st_mode&077))error("Queue snapshot must be private and owned by this user");
    FILE *f=fdopen(fd,"rb");
    if(st.st_size<8)error("Truncated queue state");
    uint64_t actual=state_checksum(f,st.st_size-8),expected;io_read(f,&expected,sizeof(expected));
    if(actual!=expected)error("Queue checksum mismatch; refusing to reset queue");
    rewind(f);uint32_t h[3];io_read(f,h,sizeof(h));if(h[0]!=0x54534451||h[1]!=PROTOCOL_VERSION||h[2]!=sizeof(struct Job))error("Incompatible queue snapshot; refusing to reset queue");
    char *saved_queue=get_string(f),*queue;create_socket_path(&queue);if(!saved_queue||strcmp(saved_queue,queue))error("Snapshot belongs to another queue");free(saved_queue);free(queue);
    io_read(f,&jobids,sizeof(jobids));io_read(f,&max_slots,sizeof(max_slots));io_read(f,&last_errorlevel,sizeof(last_errorlevel));io_read(f,&last_finished_jobid,sizeof(last_finished_jobid));
    if(jobids<0||max_slots<1)error("Invalid saved queue settings");
    free(logdir);logdir=get_string(f);int percentage;io_read(f,&percentage,sizeof(percentage));
#ifndef CPU
    setFreePercentage(percentage);
#endif
    int n;io_read(f,&n,sizeof(n));if(n<0||n>100000)error("Invalid saved environment");
    while(n--){char *e=get_string(f);if(!e||!strchr(e,'='))error("Invalid saved environment entry");putenv(e);}
    firstjob=get_jobs(f);first_finished_job=get_jobs(f);uint32_t end;io_read(f,&end,sizeof(end));uint64_t checksum;io_read(f,&checksum,sizeof(checksum));if(end!=0x454e4451||fgetc(f)!=EOF)error("Invalid queue snapshot trailer");fclose(f);
    busy_slots=0;
    for(struct Job *p=firstjob;p;p=p->next)if(p->state==RUNNING){busy_slots+=p->num_slots;
#ifndef CPU
        broadcastUsedGpus(p->num_gpus,p->gpu_ids);
#endif
    }
}

void queue_audit(const char *event,int jobid,int peer) {
    char *socket_path;create_socket_path(&socket_path);
    char *name=malloc(strlen(socket_path)+7);sprintf(name,"%s.audit",socket_path);
    int fd=open(name,O_CREAT|O_APPEND|O_WRONLY|O_NOFOLLOW,0600);
    if(fd>=0) {
        char line[256];int n=snprintf(line,sizeof(line),"time=%ld daemon=%d event=%s job=%d peer=%d slots=%d durable=%d\n",
             (long)time(NULL),getpid(),event,jobid,peer,max_slots,state_enabled());
        if(n>0)write(fd,line,n);close(fd);
    }
    free(name);free(socket_path);
}
