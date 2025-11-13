/*
 * This is a RDMA server side code. 
 *
 * Author: Animesh Trivedi 
 *         atrivedi@apache.org 
 *
 * TODO: Cleanup previously allocated resources in case of an error condition
 */

 #include "rdma_common.h"
 #include <stdbool.h>
 /* These are the RDMA resources needed to setup an RDMA connection */
 /* Event channel, where connection management (cm) related events are relayed */
 
 static char *dst = NULL;
 static bool bidirectional;
 static int loop = 1;
 static bool client_connected = false;
 struct rdma_context rdma_context;
 
 static int setup_client_resources(struct rdma_context *rdma_context)
 {
	 int ret = -1;
	 struct ibv_qp_init_attr qp_init_attr;
	 if(!rdma_context->cm_client_id){
		 rdma_error("Client id is still NULL \n");
		 return -EINVAL;
	 }
	 /* We have a valid connection identifier, lets start to allocate 
	  * resources. We need: 
	  * 1. Protection Domains (PD)
	  * 2. Memory Buffers 
	  * 3. Completion Queues (CQ)
	  * 4. Queue Pair (QP)
	  * Protection Domain (PD) is similar to a "process abstraction" 
	  * in the operating system. All resources are tied to a particular PD. 
	  * And accessing recourses across PD will result in a protection fault.
	  */
	 rdma_context->pd = ibv_alloc_pd(rdma_context->cm_client_id->verbs);
	 if (!rdma_context->pd) {
		 rdma_error("Failed to allocate a protection domain errno: %d\n",
				 -errno);
		 return -errno;
	 }
	 debug("A new protection domain is allocated at %p \n", rdma_context->pd);
 
	 rdma_context->io_completion_channel = ibv_create_comp_channel(rdma_context->cm_client_id->verbs);
	 if (!rdma_context->io_completion_channel) {
		 rdma_error("Failed to create an I/O completion event channel, %d\n",
				 -errno);
		 return -errno;
	 }
	 debug("An I/O completion event channel is created at %p \n", 
		 rdma_context->io_completion_channel);
	 
	 rdma_context->cq = ibv_create_cq(rdma_context->cm_client_id->verbs /* which device*/, 
			 CQ_CAPACITY /* maximum capacity*/, 
			 NULL /* user context, not used here */,
			 rdma_context->io_completion_channel /* which IO completion channel */, 
			 0 /* signaling vector, not used here*/);
	 if (!rdma_context->cq) {
		 rdma_error("Failed to create a completion queue (cq), errno: %d\n",
				 -errno);
		 return -errno;
	 }
	 debug("Completion queue (CQ) is created at %p with %d elements \n", 
		 rdma_context->cq, rdma_context->cq->cqe);
	 /* Ask for the event for all activities in the completion queue*/
	 ret = ibv_req_notify_cq(rdma_context->cq /* on which CQ */, 
			 0 /* 0 = all event type, no filter*/);
	 if (ret) {
		 rdma_error("Failed to request notifications on CQ errno: %d \n",
				 -errno);
		 return -errno;
	 }
	 /* Now the last step, set up the queue pair (send, recv) queues and their capacity.
	  * The capacity here is define statically but this can be probed from the 
	  * device. We just use a small number as defined in rdma_common.h */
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
		 rdma_error("Failed to create QP due to errno: %d\n", -errno);
		 return -errno;
	 }
	 /* Save the reference for handy typing but is not required */
	 rdma_context->qp = rdma_context->cm_client_id->qp;
	 printf("QP created qpn=0x%x\n", rdma_context->qp->qp_num);
	 return ret;
 }
 
 /* Starts an RDMA server by allocating basic connection resources */
 static int start_rdma_server(struct rdma_context *rdma_context) 
 {
	 struct sockaddr_in *server_addr = &rdma_context->server_sockaddr;
	 struct rdma_cm_event *cm_event = NULL;
	 int ret = -1;
	 /*  Open a channel used to report asynchronous communication event */
	 rdma_context->cm_event_channel = rdma_create_event_channel();
	 if (!rdma_context->cm_event_channel) {
		 rdma_error("Creating cm event channel failed with errno : (%d)", -errno);
		 return -errno;
	 }
	 debug("RDMA CM event channel is created successfully at %p \n", 
		 rdma_context->cm_event_channel);
	 /* rdma_cm_id is the connection identifier (like socket) which is used 
	  * to define an RDMA connection. 
	  */
	 ret = rdma_create_id(rdma_context->cm_event_channel, &rdma_context->cm_server_id, NULL, RDMA_PS_TCP);
	 if (ret) {
		 rdma_error("Creating server cm id failed with errno: %d ", -errno);
		 return -errno;
	 }
	 debug("A RDMA connection id for the server is created \n");
	 /* Explicit binding of rdma cm id to the socket credentials */
	 ret = rdma_bind_addr(rdma_context->cm_server_id, (struct sockaddr*) server_addr);
	 if (ret) {
		 rdma_error("Failed to bind server address, errno: %d \n", -errno);
		 return -errno;
	 }
	 debug("Server RDMA CM id is successfully binded \n");
	 /* Now we start to listen on the passed IP and port. However unlike
	  * normal TCP listen, this is a non-blocking call. When a new client is 
	  * connected, a new connection management (CM) event is generated on the 
	  * RDMA CM event channel from where the listening id was created. Here we
	  * have only one channel, so it is easy. */
	 ret = rdma_listen(rdma_context->cm_server_id, 8); /* backlog = 8 clients, same as TCP, see man listen*/
	 if (ret) {
		 rdma_error("rdma_listen failed to listen on server address, errno: %d ",
				 -errno);
		 return -errno;
	 }
	 printf("Server is listening successfully at: %s , port: %d \n",
			 inet_ntoa(server_addr->sin_addr),
			 ntohs(server_addr->sin_port));
	 /* now, we expect a client to connect and generate a RDMA_CM_EVNET_CONNECT_REQUEST 
	  * We wait (block) on the connection management event channel for 
	  * the connect event. 
	  */
	 ret = process_rdma_cm_event(rdma_context->cm_event_channel, 
			 RDMA_CM_EVENT_CONNECT_REQUEST,
			 &cm_event);
	 if (ret) {
		 rdma_error("Failed to get cm event, ret = %d \n" , ret);
		 return ret;
	 }
	 /* Much like TCP connection, listening returns a new connection identifier 
	  * for newly connected client. In the case of RDMA, this is stored in id 
	  * field. For more details: man rdma_get_cm_event 
	  */
	 rdma_context->cm_client_id = cm_event->id;
	 /* now we acknowledge the event. Acknowledging the event free the resources 
	  * associated with the event structure. Hence any reference to the event 
	  * must be made before acknowledgment. Like, we have already saved the 
	  * client id from "id" field before acknowledging the event. 
	  */
	 ret = rdma_ack_cm_event(cm_event);
	 if (ret) {
		 rdma_error("Failed to acknowledge the cm event errno: %d \n", -errno);
		 return -errno;
	 }
	 debug("A new RDMA client connection id is stored at %p\n", rdma_context->cm_client_id);
	 return ret;
 }
 
 /* Pre-posts a receive buffer and accepts an RDMA client connection */
 static int accept_client_connection(struct rdma_context *rdma_context)
 {
	 struct rdma_conn_param conn_param;
	 struct rdma_cm_event *cm_event = NULL;
	 struct sockaddr_in remote_sockaddr; 
	 int ret = -1;
	 if(!rdma_context->cm_client_id || !rdma_context->qp) {
		 rdma_error("Client resources are not properly setup\n");
		 return -EINVAL;
	 }
	 /* Now we accept the connection. Recall we have not accepted the connection 
	  * yet because we have to do lots of resource pre-allocation */
	 memset(&conn_param, 0, sizeof(conn_param));
	 /* this tell how many outstanding requests can we handle */
	 conn_param.initiator_depth = 3; /* For this exercise, we put a small number here */
	 /* This tell how many outstanding requests we expect other side to handle */
	 conn_param.responder_resources = 3; /* For this exercise, we put a small number */
	 ret = rdma_accept(rdma_context->cm_client_id, &conn_param);
	 if (ret) {
		 rdma_error("Failed to accept the connection, errno: %d \n", -errno);
		 return -errno;
	 }
	 /* We expect an RDMA_CM_EVNET_ESTABLISHED to indicate that the RDMA  
	 * connection has been established and everything is fine on both, server 
	 * as well as the client sides.
	 */
	 debug("Going to wait for : RDMA_CM_EVENT_ESTABLISHED event \n");
	 ret = process_rdma_cm_event(rdma_context->cm_event_channel, 
			 RDMA_CM_EVENT_ESTABLISHED,
			 &cm_event);
	 if (ret) {
		 rdma_error("Failed to get the cm event, errnp: %d \n", -errno);
		 return -errno;
	 }
	 /* We acknowledge the event */
	 ret = rdma_ack_cm_event(cm_event);
	 if (ret) {
		 rdma_error("Failed to acknowledge the cm event %d\n", -errno);
		 return -errno;
	 }
	 /* Just FYI: How to extract connection information */
	 memcpy(&remote_sockaddr /* where to save */, 
			 rdma_get_peer_addr(rdma_context->cm_client_id) /* gives you remote sockaddr */, 
			 sizeof(struct sockaddr_in) /* max size */);
	 printf("A new connection is accepted from %s \n", 
			 inet_ntoa(remote_sockaddr.sin_addr));
	 return ret;
 }
 
 /* This function sends server side buffer metadata to the connected client */
 static int exchange_metadata_with_client(struct rdma_context *rdma_context) 
 {
	 //use socket to receive and send metadata
	 int sockfd = socket(AF_INET, SOCK_DGRAM, 0);
	 struct sockaddr client_addr;
	 int client_len;
	 if (bind(sockfd, (const struct sockaddr *)&rdma_context->server_sockaddr, sizeof(rdma_context->server_sockaddr)) < 0) {
		 perror("bind 失败");
	 }
	 printf("start to recv using udp socket");
	 int recv_len = recvfrom(sockfd, &rdma_context->client_metadata_attr[0], sizeof(struct rdma_buffer_attr), 0,
		 (struct sockaddr *)&client_addr, &client_len);
	 if (recv_len < 0) {
		 perror("recvfrom 失败");
		 close(sockfd);
		 exit(EXIT_FAILURE);
	 }
	 /* if all good, then we should have client's buffer information */
	 printf("Client side buffer information is received...\n");
	 show_rdma_buffer_attr(&rdma_context->client_metadata_attr[0]);
	 printf("The client has requested buffer length of : %u bytes \n", 
		 rdma_context->client_metadata_attr[0].length);
	 /* We need to setup requested memory buffer. This is where the client will 
	 * do RDMA READs and WRITEs. */
	 rdma_context->server_buffer_mr[0] = rdma_buffer_alloc(rdma_context->pd /* which protection domain */, 
				rdma_context->client_metadata_attr[0].length /* what size to allocate */, 
				(IBV_ACCESS_LOCAL_WRITE|
				IBV_ACCESS_REMOTE_READ|
				IBV_ACCESS_REMOTE_WRITE) /* access permissions */);
	 if(!rdma_context->server_buffer_mr[0]){
		 rdma_error("Server failed to create a buffer \n");
		 /* we assume that it is due to out of memory error */
		 return -ENOMEM;
	 }
	 //send to client our's
	 rdma_context->server_metadata_attr[0].address = (uint64_t) rdma_context->server_buffer_mr[0]->addr;
	 rdma_context->server_metadata_attr[0].length = (uint32_t) rdma_context->server_buffer_mr[0]->length;
	 rdma_context->server_metadata_attr[0].stag.local_stag = (uint32_t) rdma_context->server_buffer_mr[0]->lkey;
	 if (sendto(sockfd, &rdma_context->server_metadata_attr[0], sizeof(struct rdma_buffer_attr), 0,
				 (const struct sockaddr *)&client_addr, client_len) < 0) {
		 perror("sendto 失败");
	 } else {
		 printf("send own metadata to client success\n");
	 }
 
	 if(true == bidirectional){
		 recv_len = recvfrom(sockfd, &rdma_context->client_metadata_attr[1], sizeof(struct rdma_buffer_attr), 0,
			 (struct sockaddr *)&client_addr, &client_len);
		 if (recv_len < 0) {
			 perror("recvfrom 失败");
			 close(sockfd);
			 exit(EXIT_FAILURE);
		 }
		 /* if all good, then we should have client's buffer information, lets see */
		 printf("Client side buffer information is received...\n");
		 show_rdma_buffer_attr(&rdma_context->client_metadata_attr[1]);
		 printf("The client has requested buffer length of : %u bytes \n", 
			 rdma_context->client_metadata_attr[1].length);
		 
		 rdma_context->server_buffer_mr[1] = rdma_buffer_alloc(rdma_context->pd /* which protection domain */, 
				 rdma_context->client_metadata_attr[1].length /* what size to allocate */, 
				(IBV_ACCESS_LOCAL_WRITE|
				IBV_ACCESS_REMOTE_READ|
				IBV_ACCESS_REMOTE_WRITE) /* access permissions */);
		if(!rdma_context->server_buffer_mr[1]){
			rdma_error("Server failed to create a buffer \n");
			/* we assume that it is due to out of memory error */
			return -ENOMEM;
		}
 
		rdma_context->server_metadata_attr[1].address = (uint64_t) rdma_context->server_buffer_mr[1]->addr;
		rdma_context->server_metadata_attr[1].length = (uint32_t) rdma_context->server_buffer_mr[1]->length;
		rdma_context->server_metadata_attr[1].stag.local_stag = (uint32_t) rdma_context->server_buffer_mr[1]->lkey;
		if (sendto(sockfd, &rdma_context->server_metadata_attr[1], sizeof(struct rdma_buffer_attr), 0,
					(const struct sockaddr *)&client_addr, client_len) < 0) {
			 perror("sendto 失败");
		 } else {
			 printf("send own metadata to client success\n");
		 }
	 }
	 
	 debug("Local buffer metadata has been sent to the client \n");
	 return 0;
 }
 
 
 /* This function does :
  * 1) Prepare memory buffers for RDMA operations 
  * 1) RDMA write from src -> remote buffer 
  * 2) RDMA read from remote bufer -> dst
  */ 
 //server as clinet
 #define MAX_CQE_NUM 1024
 static int server_remote_memory_ops(struct rdma_context *rdma_context) 
 {
	 struct ibv_wc wc[MAX_CQE_NUM];
	 int ret = -1;
	 struct ibv_sge server_send_sge;
	 struct ibv_send_wr server_send_wr, *bad_server_send_wr = NULL;
	 int max_wc = 1;
	 
	 /* Step 1: is to copy the local buffer into the remote buffer. We will 
	 * reuse the previous variables. */
	 /* now we fill up SGE */
	 server_send_sge.addr = (uint64_t) rdma_context->server_buffer_mr[1]->addr;
	 server_send_sge.length = (uint32_t) rdma_context->server_buffer_mr[1]->length;
	 server_send_sge.lkey = rdma_context->server_buffer_mr[1]->lkey;
	 /* now we link to the send work request */
	 bzero(&server_send_wr, sizeof(server_send_wr));
	 server_send_wr.sg_list = &server_send_sge;
	 server_send_wr.num_sge = 1;
	 
	 while(1){
		 for(int i = 0;i<loop;i++){
			 if(i != loop-1){
				 server_send_wr.send_flags &= ~IBV_SEND_SIGNALED;
			 }else{
				 server_send_wr.send_flags |= IBV_SEND_SIGNALED;
			 }
			 
			 /* we have to tell server side info for RDMA */
			 server_send_wr.opcode = IBV_WR_RDMA_WRITE;
			 server_send_wr.wr.rdma.rkey = rdma_context->client_metadata_attr[1].stag.remote_stag;
			 server_send_wr.wr.rdma.remote_addr = rdma_context->client_metadata_attr[1].address;
			 /* Now we post it */
			 //printf("src:0x%x,key:0x%x\n",server_send_sge.addr,server_send_sge.lkey);
			 //printf("dst:0x%x,key:0x%x\n",server_send_wr.wr.rdma.remote_addr,server_send_wr.wr.rdma.rkey);
			 ret = ibv_post_send(rdma_context->qp, 
					 &server_send_wr,
				 &bad_server_send_wr);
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
		 
		 server_send_sge.addr = (uint64_t) rdma_context->server_buffer_mr[1]->addr;
		 server_send_sge.length = (uint32_t) rdma_context->server_buffer_mr[1]->length;
		 server_send_sge.lkey = rdma_context->server_buffer_mr[1]->lkey;
		 /* now we link to the send work request */
		 bzero(&server_send_wr, sizeof(server_send_wr));
		 server_send_wr.sg_list = &server_send_sge;
		 server_send_wr.num_sge = 1;
		 /* we have to tell server side info for RDMA */
		 server_send_wr.wr.rdma.rkey = rdma_context->client_metadata_attr[1].stag.remote_stag;
		 server_send_wr.wr.rdma.remote_addr = rdma_context->client_metadata_attr[1].address;
		 /* Now we post it */
		 for(int i = 0;i<loop;i++){
			 if(i != loop-1){
				 server_send_wr.send_flags &= ~IBV_SEND_SIGNALED;
			 }else{
				 server_send_wr.send_flags |= IBV_SEND_SIGNALED;
			 }
			 
			 /* we have to tell server side info for RDMA */
			 server_send_wr.opcode = IBV_WR_RDMA_READ;
			 /* Now we post it */
			 ret = ibv_post_send(rdma_context->qp, 
					 &server_send_wr,
				 &bad_server_send_wr);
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
 
 /* This is server side logic. Server passively waits for the client to call 
  * rdma_disconnect() and then it will clean up its resources */
 static void* disconnect_and_cleanup(struct rdma_context *rdma_context)
 {
	 struct rdma_cm_event *cm_event = NULL;
	 int ret = -1;
	 while (!client_connected){
	 }
	 
		/* Now we wait for the client to send us disconnect event */
		debug("Waiting for cm event: RDMA_CM_EVENT_DISCONNECTED\n");
		ret = process_rdma_cm_event(rdma_context->cm_event_channel, 
				RDMA_CM_EVENT_DISCONNECTED, 
				&cm_event);
		if (ret) {
			rdma_error("Failed to get disconnect event, ret = %d \n", ret);
			return NULL;
		}
	 /* We acknowledge the event */
	 ret = rdma_ack_cm_event(cm_event);
	 if (ret) {
		 rdma_error("Failed to acknowledge the cm event %d\n", -errno);
		 return NULL;
	 }
	 printf("A disconnect event is received from the client...\n");
	 /* We free all the resources */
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
	 rdma_buffer_free(rdma_context->server_buffer_mr[0]);	
	 rdma_buffer_free(rdma_context->server_buffer_mr[1]);
	 rdma_buffer_deregister(rdma_context->server_buffer_mr[0]);
	 rdma_buffer_deregister(rdma_context->server_buffer_mr[1]);
	 /* Destroy protection domain */
	 ret = ibv_dealloc_pd(rdma_context->pd);
	 if (ret) {
		 rdma_error("Failed to destroy client protection domain cleanly, %d \n", -errno);
		 // we continue anyways;
	 }
	 /* Destroy rdma server id */
	 ret = rdma_destroy_id(rdma_context->cm_server_id);
	 if (ret) {
		 rdma_error("Failed to destroy server id cleanly, %d \n", -errno);
		 // we continue anyways;
	 }
	 rdma_destroy_event_channel(rdma_context->cm_event_channel);
	 printf("Server shut-down is complete \n");
	 return NULL;
 }
 
 
 void usage() 
 {
	 printf("Usage:\n");
	 printf("rdma_server: [-a <server_addr>] [-p <server_port>]\n");
	 printf("(default port is %d)\n", DEFAULT_RDMA_PORT);
	 exit(1);
 }
 
 int main(int argc, char **argv) 
 {
	 int ret, option;
	 bidirectional = false;
	 memset(&rdma_context, 0, sizeof(rdma_context));
	 struct sockaddr_in *server_sockaddr = &rdma_context.server_sockaddr;
	 server_sockaddr->sin_family = AF_INET; /* standard IP NET address */
	 server_sockaddr->sin_addr.s_addr = htonl(INADDR_ANY); /* passed address */
	 pthread_t handle_disconnet_thread;
	 pthread_create(&handle_disconnet_thread, NULL, disconnect_and_cleanup, NULL);
	 /* Parse Command Line Arguments, not the most reliable code */
	 while ((option = getopt(argc, argv, "a:p:n:b")) != -1) {
		 switch (option) {
			 case 'a':
				 /* Remember, this will overwrite the port info */
				 ret = get_addr(optarg, (struct sockaddr*)server_sockaddr);
				 if (ret) {
					 rdma_error("Invalid IP \n");
					  return ret;
				 }
				 break;
			 case 'p':
				 /* passed port to listen on */
				 server_sockaddr->sin_port = htons(strtol(optarg, NULL, 0)); 
				 break;
			 case 'n':
				 loop = atoi(optarg);
				 if(loop > MAX_CQE_NUM){
					 printf("loop is bigger than MAX_CQE_NUM,use MAX_CQE_NUM(%d) instead\n",MAX_CQE_NUM);
					 loop = MAX_CQE_NUM;
				 }
				 printf("Loop count is %d \n", loop);
				 break;
			 case 'b': // Handle the new bidirectional flag
				 bidirectional = true;
				 printf("Bidirectional mode enabled\n");
				 break;
			 default:
				 usage();
				 break;
		 }
	 }
	 if(!server_sockaddr->sin_port) {
		 /* If still zero, that mean no port info provided */
		 server_sockaddr->sin_port = htons(DEFAULT_RDMA_PORT); /* use default port */
	  }
	 ret = start_rdma_server(&rdma_context);
	 if (ret) {
		 rdma_error("RDMA server failed to start cleanly, ret = %d \n", ret);
		 return ret;
	 }
	 ret = setup_client_resources(&rdma_context);
	 if (ret) { 
		 rdma_error("Failed to setup client resources, ret = %d \n", ret);
		 return ret;
	 }
	 ret = accept_client_connection(&rdma_context);
	 if (ret) {
		 rdma_error("Failed to handle client cleanly, ret = %d \n", ret);
		 return ret;
	 }
	 client_connected = true;
	 ret = exchange_metadata_with_client(&rdma_context);
	 if (ret) {
		 rdma_error("Failed to send server metadata to the client, ret = %d \n", ret);
		 return ret;
	 }
	 printf("send server metadata to the client successfully\n");
	 //now,client can do remote memory ops,if we are in bidirectional mode,start server remote memory ops
	 if(bidirectional){
		 ret = server_remote_memory_ops(&rdma_context);
		 if (ret) {
			 rdma_error("Failed to finish remote memory ops, ret = %d \n", ret);
			 return ret;
		 }
	 }
	 
	 disconnect_and_cleanup(&rdma_context);
	 
	 return 0;
 }
 