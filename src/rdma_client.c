/*
 * An example RDMA client side code. 
 * Author: Animesh Trivedi 
 *         atrivedi@apache.org
 */

#include "rdma_common.h"
#include "pthread.h"
#include <sys/time.h>
#include <inttypes.h>
#include <stdbool.h>
#include <signal.h>

/* These are basic RDMA resources */
/* These are RDMA connection related resources */

/* Source and Destination buffers, where RDMA operations source and sink */
static long long int msg_len;
bool force_quit = false;
static bool bidirectional = false;
static int loop = 1;

struct rdma_context rdma_context;

/* This function prepares client side connection resources for an RDMA connection */
static int client_prepare_connection(struct rdma_context *rdma_context)
{
	struct rdma_cm_event *cm_event = NULL;
	int ret = -1;
	/*  Open a channel used to report asynchronous communication event */
	rdma_context->cm_event_channel = rdma_create_event_channel();
	if (!rdma_context->cm_event_channel) {
		rdma_error("Creating cm event channel failed, errno: %d \n", -errno);
		return -errno;
	}
	debug("RDMA CM event channel is created at : %p \n", rdma_context->cm_event_channel);
	/* rdma_cm_id is the connection identifier (like socket) which is used 
	 * to define an RDMA connection. 
	 */
	ret = rdma_create_id(rdma_context->cm_event_channel, &rdma_context->cm_client_id, 
			NULL,
			RDMA_PS_TCP);
	if (ret) {
		rdma_error("Creating cm id failed with errno: %d \n", -errno); 
		return -errno;
	}
	/* Resolve destination and optional source addresses from IP addresses  to
	 * an RDMA address.  If successful, the specified rdma_cm_id will be bound
	 * to a local device. */
	ret = rdma_resolve_addr(rdma_context->cm_client_id, NULL, (struct sockaddr*) &rdma_context->server_sockaddr, 2000);
	if (ret) {
		rdma_error("Failed to resolve address, errno: %d \n", -errno);
		return -errno;
	}
	debug("waiting for cm event: RDMA_CM_EVENT_ADDR_RESOLVED\n");
	ret  = process_rdma_cm_event(rdma_context->cm_event_channel, 
			RDMA_CM_EVENT_ADDR_RESOLVED,
			&cm_event);
	if (ret) {
		rdma_error("Failed to receive a valid event, ret = %d \n", ret);
		return ret;
	}
	/* we ack the event */
	ret = rdma_ack_cm_event(cm_event);
	if (ret) {
		rdma_error("Failed to acknowledge the CM event, errno: %d\n", -errno);
		return -errno;
	}
	debug("RDMA address is resolved \n");

	 /* Resolves an RDMA route to the destination address in order to 
	  * establish a connection */
	ret = rdma_resolve_route(rdma_context->cm_client_id, 2000);
	if (ret) {
		rdma_error("Failed to resolve route, erno: %d \n", -errno);
	       return -errno;
	}
	debug("waiting for cm event: RDMA_CM_EVENT_ROUTE_RESOLVED\n");
	ret = process_rdma_cm_event(rdma_context->cm_event_channel, 
			RDMA_CM_EVENT_ROUTE_RESOLVED,
			&cm_event);
	if (ret) {
		rdma_error("Failed to receive a valid event, ret = %d \n", ret);
		return ret;
	}
	/* we ack the event */
	ret = rdma_ack_cm_event(cm_event);
	if (ret) {
		rdma_error("Failed to acknowledge the CM event, errno: %d \n", -errno);
		return -errno;
	}
	printf("Trying to connect to server at : %s port: %d \n", 
			inet_ntoa(rdma_context->server_sockaddr.sin_addr),
			ntohs(rdma_context->server_sockaddr.sin_port));
	/* Protection Domain (PD) is similar to a "process abstraction" 
	 * in the operating system. All resources are tied to a particular PD. 
	 * And accessing recourses across PD will result in a protection fault.
	 */
	rdma_context->pd = ibv_alloc_pd(rdma_context->cm_client_id->verbs);
	if (!rdma_context->pd) {
		rdma_error("Failed to alloc pd, errno: %d \n", -errno);
		return -errno;
	}
	debug("pd allocated at %p \n", rdma_context->pd);
	/* Now we need a completion channel, were the I/O completion 
	 * notifications are sent. Remember, this is different from connection 
	 * management (CM) event notifications. 
	 * A completion channel is also tied to an RDMA device, hence we will 
	 * use cm_client_id->verbs. 
	 */
	rdma_context->io_completion_channel = ibv_create_comp_channel(rdma_context->cm_client_id->verbs);
	if (!rdma_context->io_completion_channel) {
		rdma_error("Failed to create IO completion event channel, errno: %d\n",
			       -errno);
	return -errno;
	}
	debug("completion event channel created at : %p \n", rdma_context->io_completion_channel);
	/* Now we create a completion queue (CQ) where actual I/O 
	 * completion metadata is placed. The metadata is packed into a structure 
	 * called struct ibv_wc (wc = work completion). ibv_wc has detailed 
	 * information about the work completion. An I/O request in RDMA world 
	 * is called "work" ;) 
	 */
	rdma_context->cq = ibv_create_cq(rdma_context->cm_client_id->verbs /* which device*/, 
			CQ_CAPACITY /* maximum capacity*/, 
			NULL /* user context, not used here */,
			rdma_context->io_completion_channel /* which IO completion channel */, 
			0 /* signaling vector, not used here*/);
	if (!rdma_context->cq) {
		rdma_error("Failed to create CQ, errno: %d \n", -errno);
		return -errno;
	}
	debug("CQ created at %p with %d elements \n", rdma_context->cq, rdma_context->cq->cqe);
	ret = ibv_req_notify_cq(rdma_context->cq, 0);
	if (ret) {
		rdma_error("Failed to request notifications, errno: %d\n", -errno);
		return -errno;
	}
       /* Now the last step, set up the queue pair (send, recv) queues and their capacity.
         * The capacity here is define statically but this can be probed from the 
	 * device. We just use a small number as defined in rdma_common.h */
	struct ibv_qp_init_attr qp_init_attr;
	bzero(&qp_init_attr, sizeof qp_init_attr);
	qp_init_attr.cap.max_recv_sge = MAX_SGE; /* Maximum SGE per receive posting */
	qp_init_attr.cap.max_recv_wr = MAX_WR; /* Maximum receive posting capacity */
	qp_init_attr.cap.max_send_sge = MAX_SGE; /* Maximum SGE per send posting */
	qp_init_attr.cap.max_send_wr = MAX_WR; /* Maximum send posting capacity */
	qp_init_attr.qp_type = IBV_QPT_RC; /* QP type, RC = Reliable connection */
	/* We use same completion queue, but one can use different queues */
	qp_init_attr.recv_cq = rdma_context->cq; /* Where should I notify for receive completion operations */
	qp_init_attr.send_cq = rdma_context->cq; /* Where should I notify for send completion operations */
	/*Lets create a QP */
	ret = rdma_create_qp(rdma_context->cm_client_id /* which connection id */,
		rdma_context->pd /* which protection domain*/,
			&qp_init_attr /* Initial attributes */);
	if (ret) {
		rdma_error("Failed to create QP, errno: %d \n", -errno);
	       return -errno;
	}
	rdma_context->qp = rdma_context->cm_client_id->qp;
	printf("QP created qpn=0x%x \n", rdma_context->qp->qp_num);
	return 0;
}

/* Connects to the RDMA server */
static int client_connect_to_server(struct rdma_context *rdma_context) 
{
	struct rdma_conn_param conn_param;
	struct rdma_cm_event *cm_event = NULL;
	int ret = -1;
	bzero(&conn_param, sizeof(conn_param));
	conn_param.initiator_depth = 3;
	conn_param.responder_resources = 3;
	conn_param.retry_count = 3; // if fail, then how many times to retry
	ret = rdma_connect(rdma_context->cm_client_id, &conn_param);
	if (ret) {
		rdma_error("Failed to connect to remote host , errno: %d\n", -errno);
		return -errno;
	}
	debug("waiting for cm event: RDMA_CM_EVENT_ESTABLISHED\n");
	ret = process_rdma_cm_event(rdma_context->cm_event_channel, 
			RDMA_CM_EVENT_ESTABLISHED,
			&cm_event);
	if (ret) {
		rdma_error("Failed to get cm event, ret = %d \n", ret);
	       return ret;
	}
	ret = rdma_ack_cm_event(cm_event);
	if (ret) {
		rdma_error("Failed to acknowledge cm event, errno: %d\n", 
			       -errno);
		return -errno;
	}
	struct sockaddr_in local_sockaddr; 
	printf("trying to get local ip\n");
	//client_sockaddr.sin_addr = cm_client_id->route.addr.src_addr;
	memcpy(&local_sockaddr /* where to save */, 
		rdma_get_local_addr(rdma_context->cm_client_id) /* gives you remote sockaddr */, 
		sizeof(struct sockaddr_in) /* max size */);
	rdma_context->client_sockaddr.sin_addr = local_sockaddr.sin_addr;
	printf("The client is connected successfully,using local ip %s \n",inet_ntoa(rdma_context->client_sockaddr.sin_addr));
	return 0;
}

/* Exchange buffer metadata with the server. The client sends its, and then receives
 * from the server. The client-side metadata on the server is _not_ used because
 * this program is client driven. But it shown here how to do it for the illustration
 * purposes
 */
static int client_xchange_metadata_with_server(struct rdma_context *rdma_context)
{
	int ret = -1;
	int sockfd = socket(AF_INET, SOCK_DGRAM, 0);
	int client_len;
	if (bind(sockfd, (const struct sockaddr *)&rdma_context->client_sockaddr, 
			sizeof(rdma_context->client_sockaddr)) < 0) {
        perror("bind 失败");
    }
	rdma_context->client_buffer_mr[0] = rdma_buffer_alloc(rdma_context->pd,
			msg_len,
			(IBV_ACCESS_LOCAL_WRITE|
			 IBV_ACCESS_REMOTE_READ|
			 IBV_ACCESS_REMOTE_WRITE));
	if(!rdma_context->client_buffer_mr[0]){
		rdma_error("Failed to register the first buffer, ret = %d \n", ret);
		return ret;
	}
	/* we prepare metadata for the first buffer */
	rdma_context->client_metadata_attr[0].address = (uint64_t) rdma_context->client_buffer_mr[0]->addr; 
	rdma_context->client_metadata_attr[0].length = rdma_context->client_buffer_mr[0]->length; 
	rdma_context->client_metadata_attr[0].stag.local_stag = rdma_context->client_buffer_mr[0]->lkey;
	sendto(sockfd,&rdma_context->client_metadata_attr[0],sizeof(struct rdma_buffer_attr),0,
	                 (const struct sockaddr *)&rdma_context->server_sockaddr, 
					 sizeof(rdma_context->server_sockaddr));
	struct sockaddr remote_addr;
	int remote_addr_len;
	int recv_len = recvfrom(sockfd, &rdma_context->server_metadata_attr[0], sizeof(struct rdma_buffer_attr), 0,
		(struct sockaddr *)&remote_addr, &remote_addr_len);
	//maybe we should compare remote_addr and server_sockaddr?todo...
	if (recv_len < 0) {
		perror("recvfrom 失败");
		close(sockfd);
		exit(EXIT_FAILURE);
	}

	printf("Server sent us its buffer location and credentials, showing \n");
	show_rdma_buffer_attr(&rdma_context->server_metadata_attr[0]);

	if(true == bidirectional){
		rdma_context->client_buffer_mr[1] = rdma_buffer_alloc(rdma_context->pd,
			msg_len,
			(IBV_ACCESS_LOCAL_WRITE|
			 IBV_ACCESS_REMOTE_READ|
			 IBV_ACCESS_REMOTE_WRITE));
		if(!rdma_context->client_buffer_mr[1]){
			rdma_error("Failed to register the first buffer, ret = %d \n", ret);
			return ret;
		}
		/* we prepare metadata for the first buffer */
		rdma_context->client_metadata_attr[1].address = (uint64_t) rdma_context->client_buffer_mr[1]->addr; 
		rdma_context->client_metadata_attr[1].length = rdma_context->client_buffer_mr[1]->length; 
		rdma_context->client_metadata_attr[1].stag.local_stag = rdma_context->client_buffer_mr[1]->lkey;
		sendto(sockfd,&rdma_context->client_metadata_attr[1],sizeof(struct rdma_buffer_attr),0,
						(const struct sockaddr *)&rdma_context->server_sockaddr, 
						sizeof(rdma_context->server_sockaddr));
		int recv_len = recvfrom(sockfd, &rdma_context->server_metadata_attr[1], sizeof(struct rdma_buffer_attr), 0,
			(struct sockaddr *)&remote_addr, &remote_addr_len);
		if (recv_len < 0) {
			perror("recvfrom 失败");
			close(sockfd);
			exit(EXIT_FAILURE);
		}	
		printf("Server sent us its buffer location and credentials, showing \n");
		show_rdma_buffer_attr(&rdma_context->server_metadata_attr[1]);
	}

	close(sockfd);
	return 0;
}

/* This function does :
 * 1) Prepare memory buffers for RDMA operations 
 * 1) RDMA write from src -> remote buffer 
 * 2) RDMA read from remote bufer -> dst
 */ 

static int client_remote_memory_ops(struct rdma_context *rdma_context) 
{
	struct ibv_wc wc[MAX_CQE_NUM];
	int ret = -1;
	struct ibv_sge client_send_sge;
	struct ibv_send_wr client_send_wr, *bad_client_send_wr = NULL;
	//int max_wc = MAX_CQE_NUM;
	int max_wc = 1;
	/* Step 1: is to copy the local buffer into the remote buffer. We will 
	* reuse the previous variables. */
	/* now we fill up SGE */
	client_send_sge.addr = (uint64_t) rdma_context->client_buffer_mr[0]->addr;
	client_send_sge.length = (uint32_t) rdma_context->client_buffer_mr[0]->length;
	client_send_sge.lkey = rdma_context->client_buffer_mr[0]->lkey;
	/* now we link to the send work request */
	bzero(&client_send_wr, sizeof(client_send_wr));
	client_send_wr.sg_list = &client_send_sge;
	client_send_wr.num_sge = 1;
	
	while(!force_quit){
		for(int i = 0;i<loop;i++){
			if(i != loop-1){
				client_send_wr.send_flags &= ~IBV_SEND_SIGNALED;
			}else{
				client_send_wr.send_flags |= IBV_SEND_SIGNALED;
			}
			
			/* we have to tell server side info for RDMA */
			client_send_wr.opcode = IBV_WR_RDMA_WRITE;
			client_send_wr.wr.rdma.rkey = rdma_context->server_metadata_attr[0].stag.remote_stag;
			client_send_wr.wr.rdma.remote_addr = rdma_context->server_metadata_attr[0].address;
			/* Now we post it */
			ret = ibv_post_send(rdma_context->qp, 
					&client_send_wr,
				&bad_client_send_wr);
			if (ret) {
				rdma_error("Failed to write client src buffer, errno: %d \n", 
						-errno);
				return -errno;
			}
		}
		int total_wc = 0;
       	do {
	       ret = ibv_poll_cq(rdma_context->cq /* the CQ, we got notification for */, 
		       max_wc - total_wc /* number of remaining WC elements*/,
		       &wc[0] + total_wc/* where to store */);
	       if (ret < 0) {
		       rdma_error("Failed to poll cq for wc due to %d \n", ret);
		       /* ret is errno here */
		       return ret;
	       }
	       total_wc += ret;
       } while (total_wc < max_wc); 
	   for(int j = 0;j < max_wc;j++){
			if(wc[j].status != IBV_WC_SUCCESS){
				rdma_error("Work completion (WC) has error status: %s index of %d \n", 
				ibv_wc_status_str(wc[j].status),j);
				return -1;
			}
	   }
		
		#if 1
		/* Now we prepare a READ using same variables but for destination */
		
		client_send_sge.addr = (uint64_t) rdma_context->client_buffer_mr[0]->addr;
		client_send_sge.length = (uint32_t) rdma_context->client_buffer_mr[0]->length;
		client_send_sge.lkey = rdma_context->client_buffer_mr[0]->lkey;
		/* now we link to the send work request */
		bzero(&client_send_wr, sizeof(client_send_wr));
		client_send_wr.sg_list = &client_send_sge;
		client_send_wr.num_sge = 1;
		/* we have to tell server side info for RDMA */
		client_send_wr.wr.rdma.rkey = rdma_context->server_metadata_attr[0].stag.remote_stag;
		client_send_wr.wr.rdma.remote_addr = rdma_context->server_metadata_attr[0].address;
		/* Now we post it */
		for(int i = 0;i<loop;i++){
			if(i != loop-1){
				client_send_wr.send_flags &= ~IBV_SEND_SIGNALED;
			}else{
				client_send_wr.send_flags |= IBV_SEND_SIGNALED;
			}
			
			/* we have to tell server side info for RDMA */
			client_send_wr.opcode = IBV_WR_RDMA_READ;
			/* Now we post it */
			ret = ibv_post_send(rdma_context->qp, 
					&client_send_wr,
				&bad_client_send_wr);
			if (ret) {
				rdma_error("Failed to write client src buffer, errno: %d \n", 
						-errno);
				return -errno;
			}
		}
		total_wc = 0;
       	do {
	       ret = ibv_poll_cq(rdma_context->cq /* the CQ, we got notification for */, 
		       max_wc - total_wc /* number of remaining WC elements*/,
		       &wc[0] + total_wc/* where to store */);
	       if (ret < 0) {
		       rdma_error("Failed to poll cq for wc due to %d \n", ret);
		       /* ret is errno here */
		       return ret;
	       }
	       total_wc += ret;
       } while (total_wc < max_wc); 
	   for(int j = 0;j < max_wc;j++){
			if(wc[j].status != IBV_WC_SUCCESS){
				rdma_error("Work completion (WC) has error status: %s index of %d \n", 
				ibv_wc_status_str(wc[j].status),j);
				return -1;
			}
	   }
		//debug("Client side READ is complete \n");
		#endif
	}
	return 0;
}

/* This function disconnects the RDMA connection from the server and cleans up 
 * all the resources.
 */
static int client_disconnect_and_clean(struct rdma_context *rdma_context)
{
	struct rdma_cm_event *cm_event = NULL;
	int ret = -1;
	/* active disconnect from the client side */
	ret = rdma_disconnect(rdma_context->cm_client_id);
	if (ret) {
		rdma_error("Failed to disconnect, errno: %d \n", -errno);
		//continuing anyways
	}
	ret = process_rdma_cm_event(rdma_context->cm_event_channel, 
			RDMA_CM_EVENT_DISCONNECTED,
			&cm_event);
	if (ret) {
		rdma_error("Failed to get RDMA_CM_EVENT_DISCONNECTED event, ret = %d\n",
				ret);
		//continuing anyways 
	}
	ret = rdma_ack_cm_event(cm_event);
	if (ret) {
		rdma_error("Failed to acknowledge cm event, errno: %d\n", 
			       -errno);
		//continuing anyways
	}
	/* Destroy QP */
	rdma_destroy_qp(rdma_context->cm_client_id);
	/* Destroy client cm id */
	ret = rdma_destroy_id(rdma_context->cm_client_id);
	if (ret) {
		rdma_error("Failed to destroy client id cleanly, %d \n", -errno);
		// we continue anyways;
	}
	/* Destroy CQ */
	ret = ibv_destroy_cq(rdma_context->cq);
	if (ret) {
		rdma_error("Failed to destroy completion queue cleanly, %d \n", -errno);
		// we continue anyways;
	}
	/* Destroy completion channel */
	ret = ibv_destroy_comp_channel(rdma_context->io_completion_channel);
	if (ret) {
		rdma_error("Failed to destroy completion channel cleanly, %d \n", -errno);
		// we continue anyways;
	}
	/* Destroy memory buffers */
	rdma_buffer_free(rdma_context->client_buffer_mr[0]);
	rdma_buffer_free(rdma_context->client_buffer_mr[1]);
	rdma_buffer_deregister(rdma_context->client_buffer_mr[0]);	
	rdma_buffer_deregister(rdma_context->client_buffer_mr[1]);
	/* Destroy protection domain */
	ret = ibv_dealloc_pd(rdma_context->pd);
	if (ret) {
		rdma_error("Failed to destroy client protection domain cleanly, %d \n", -errno);
		// we continue anyways;
	}
	rdma_destroy_event_channel(rdma_context->cm_event_channel);
	printf("Client resource clean up is complete \n");
	return 0;
}

double get_cpu_frequency_hz() {
    FILE *fp;
    unsigned long freq_khz = 0;
    const char *path = "/sys/devices/system/cpu/cpu0/cpufreq/scaling_cur_freq";

    fp = fopen(path, "r");
    if (!fp) {
        perror("⚠️ 无法打开 CPU 频率文件（可能需要 root 或频率未启用）");
        // 返回一个默认值，比如 2.5 GHz，仅用于演示
        return -1;
    }

    if (fscanf(fp, "%lu", &freq_khz) != 1) {
        perror("⚠️  读取 CPU 频率失败");
        fclose(fp);
        return -1;
    }
    fclose(fp);

    double freq_hz = (double)freq_khz * 1000.0;
    printf("[INFO] 当前 CPU 频率: %.2f kHz = %.2f MHz = %.2f GHz\n",
           (double)freq_khz, (double)freq_khz / 1000.0, freq_hz / 1e9);
    return freq_hz;
}

// =============================================
// 工具函数：读取 CPU 的 Time Stamp Counter (TSC)
// 使用 rdtsc 指令
// =============================================
static inline uint64_t rdtsc() {
    uint32_t lo, hi;
    __asm__ volatile ("rdtsc" : "=a"(lo), "=d"(hi));
    return ((uint64_t)hi << 32) | lo;
}

#define TX_BYTES_FILE   "/sys/class/infiniband/mlx5_2/ports/1/counters/port_xmit_data"
#define TX_PACKETS_FILE "/sys/class/infiniband/mlx5_2/ports/1/counters/port_xmit_packets"
// 读取 sysfs 文件中的 uint64_t 数值
uint64_t read_sysfs_uint64(const char *path) {
    FILE *fp = fopen(path, "r");
    if (!fp) {
        fprintf(stderr, "❌ 无法打开文件 %s: %s\n", path, strerror(errno));
        return 0;
    }

    uint64_t value = 0;
    if (fscanf(fp, "%" SCNu64 , &value) != 1) {
        fprintf(stderr, "❌ 读取文件 %s 失败，内容可能不是数字\n", path);
        fclose(fp);
        return 0;
    }

    fclose(fp);
    return value;
}

void *print_bw(){
	struct timeval start, end;
	while (1)
	{
		gettimeofday(&start, NULL);
		uint64_t prev_tx_bytes = read_sysfs_uint64(TX_BYTES_FILE);
        uint64_t prev_tx_packets = read_sysfs_uint64(TX_PACKETS_FILE);
		sleep(1);
		gettimeofday(&end, NULL);
		uint64_t curr_tx_bytes = read_sysfs_uint64(TX_BYTES_FILE);
        uint64_t curr_tx_packets = read_sysfs_uint64(TX_PACKETS_FILE);
		uint64_t bytes_diff = curr_tx_bytes - prev_tx_bytes;
		uint64_t pkts_diff = curr_tx_packets - prev_tx_packets;
		double timeuse = 1000000 * ( end.tv_sec - start.tv_sec ) + end.tv_usec - start.tv_usec; 
		
		//printf("bytes_diff:%ld,pkts_diff:%ld,timeuse=%ld\n",bytes_diff,pkts_diff,timeuse);
		double bandwidth_pkts_per_sec = pkts_diff;
		double bandwidth_bytes_per_sec = bytes_diff;
		double bandwidth_mpkt_per_sec = bandwidth_pkts_per_sec / (1024 * 1024);
		double bandwidth_mbit_per_sec = bandwidth_bytes_per_sec / (1024 * 1024) * 8;

		// 打印带宽结果
		printf("      %.2f Mpps,      %.2f Mbps\n", bandwidth_mpkt_per_sec,bandwidth_mbit_per_sec);
	}
	
}

// Thread function to handle signals
void* signal_thread(void* arg) {
    sigset_t set;
    int sig;
    
    // Initialize signal set
    sigemptyset(&set);
    sigaddset(&set, SIGINT);
    
    // Block signals for all threads except this one
    pthread_sigmask(SIG_BLOCK, &set, NULL);
    
    // Wait for signal
    while (1) {
        sigwait(&set, &sig);
        if (sig == SIGINT) {
            printf("\nReceived Ctrl+C, requesting shutdown...\n");
            force_quit = true;
            break;
        }
    }
    
    return NULL;
}

void usage() {
	printf("Usage:\n");
	printf("rdma_client: [-a <server_addr>] [-p <server_port>] -s string (required)\n");
	printf("(default IP is 127.0.0.1 and port is %d)\n", DEFAULT_RDMA_PORT);
	exit(1);
}

int main(int argc, char **argv) {
	int ret, option;
	pthread_t signal_tid;
    sigset_t set;
	sigemptyset(&set);
    sigaddset(&set, SIGINT);
    pthread_sigmask(SIG_BLOCK, &set, NULL);
    memset(&rdma_context,0, sizeof(rdma_context));
    // Create signal handling thread
    ret = pthread_create(&signal_tid, NULL, signal_thread, NULL);
    if (ret) {
        rdma_error("Failed to create signal handling thread, ret = %d \n", ret);
        return ret;
    }
	struct sockaddr_in *server_sockaddr = &rdma_context.server_sockaddr;
	struct sockaddr_in *client_sockaddr= &rdma_context.client_sockaddr;
	server_sockaddr->sin_family = AF_INET;
	client_sockaddr->sin_family = AF_INET;
	server_sockaddr->sin_addr.s_addr = htonl(INADDR_LOOPBACK);
	pthread_t report_bw_thread_id;
	/* Parse Command Line Arguments */
	while ((option = getopt(argc, argv, "s:a:p:n:b")) != -1) {
		switch (option) {
			case 's':
				msg_len = strtol(optarg, NULL, 10);
			    printf("Passed msg len is : %d \n",msg_len);
				
				break;
			case 'a':
				/* remember, this overwrites the port info */
				ret = get_addr(optarg, (struct sockaddr*) server_sockaddr);
				if (ret) {
					rdma_error("Invalid IP \n");
					return ret;
				}
				break;
			case 'p':
				/* passed port to listen on */
				server_sockaddr->sin_port = htons(strtol(optarg, NULL, 0)); 
				client_sockaddr->sin_port = server_sockaddr->sin_port;
				break;
			case 'n':
				loop = atoi(optarg);
				if(loop > MAX_CQE_NUM){
					printf("loop is bigger than MAX_CQE_NUM,use MAX_CQE_NUM(%d) instead\n",MAX_CQE_NUM);
					loop = MAX_CQE_NUM;
				}
				printf("Loop count is %d \n", loop);
				break;
			case 'b':
				bidirectional = true;
				break;
			default:
				usage();
				break;
			}
		}
	if (!server_sockaddr->sin_port) {
	  /* no port provided, use the default port */
	  server_sockaddr->sin_port = htons(DEFAULT_RDMA_PORT);
	  client_sockaddr->sin_port = htons(DEFAULT_RDMA_PORT);
	}
	
	ret = client_prepare_connection(&rdma_context);
	if (ret) { 
		rdma_error("Failed to setup client connection , ret = %d \n", ret);
		return ret;
	 }
	ret = client_connect_to_server(&rdma_context);
	if (ret) { 
		rdma_error("Failed to setup client connection , ret = %d \n", ret);
		return ret;
	}

	ret = client_xchange_metadata_with_server(&rdma_context);
	if (ret) {
		rdma_error("Failed to setup client connection , ret = %d \n", ret);
		return ret;
	}
	
	ret = client_remote_memory_ops(&rdma_context);
	if (ret) {
		rdma_error("Failed to finish remote memory ops, ret = %d \n", ret);
		return ret;
	}
	
	ret = client_disconnect_and_clean(&rdma_context);
	if (ret) {
		rdma_error("Failed to cleanly disconnect and clean up resources \n");
	}
	return ret;
}

