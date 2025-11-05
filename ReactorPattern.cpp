#include <map>
#include <thread>
#include <iostream>
#include <vector>
#include <atomic>
#include <mutex>
#include <utility>
#include <chrono>
#include <memory>
#include <cstdlib>
#include <string>
#include <cstring>
#include <cstdio>
#include <sys/socket.h> // socket interface
#include <sys/epoll.h>  // epoll interface
#include <netinet/in.h> // struct sockaddr_in    
#include <arpa/inet.h>  // IP addr convertion 
#include <netdb.h>   
// File descriptor controller
#include <fcntl.h>          
#include <unistd.h>
#include <stdio.h>
#include <pthread.h>
#include <boost/scoped_ptr.hpp>
#include <boost/asio/thread_pool.hpp>
#include <boost/bind.hpp>
#include <boost/thread.hpp>
using namespace std;

class CSocket
{
public:
	CSocket() : m_iCurrent(0)
	{
		m_messages.reserve(COUNT_TEST_MESSAGES);
		for (size_t i = 0; i < COUNT_TEST_MESSAGES; ++i)
		{
			std::string strMessage = "Message " + std::to_string(i);
			m_messages.push_back(strMessage);
		}
	}

	std::string GetNextMessage()
	{
		std::string strCurrentValue = m_messages[m_iCurrent++];
		if (m_iCurrent == COUNT_TEST_MESSAGES)
		{
			m_iCurrent = 0;
		}
		return strCurrentValue;
	}

private:
	std::vector<std::string> m_messages;
	size_t m_iCurrent;
	static const size_t COUNT_TEST_MESSAGES = 1000;
};

class EventPoller
{
public:
	static const int NO_FLAGS = 0;
	static const int BLOCK_INDEFINITELY = -1;
	static const int MAX_EVENTS = 3;

	void Initialize(int listeningSocket, int poolSize)
	{
		m_listeningSocket = listeningSocket;
		m_poolPtr.reset(new boost::asio::thread_pool(poolSize));
	}

	CSocket* FindSocket(int in_fd)
	{
		if (m_watchedSockets.find(in_fd) != m_watchedSockets.end())
		{
			std::cout << "EventPoller::FindSocket - found Socket data for file descriptor : " << in_fd << std::endl;
			return m_watchedSockets[in_fd];
		}
		return NULL;
	}

	void HandleNewConnectionEvent()
	{
		struct sockaddr in_addr;
		socklen_t in_len = sizeof in_addr;
		// No need to make these sockets non blocking since accept4() takes care of it.
		int connFd = accept4(m_listeningSocket, &in_addr, &in_len, SOCK_NONBLOCK | SOCK_CLOEXEC);

		// Print host and service info.
		char hbuf[NI_MAXHOST], sbuf[NI_MAXSERV];
		int retval = getnameinfo(&in_addr, in_len, hbuf, sizeof hbuf, sbuf, sizeof sbuf, NI_NUMERICHOST | NI_NUMERICSERV);
		if (retval == 0)
		{
			printf("EventPoller::HandleNewConnectionEvent - accepted connection on file descriptor %d (host=%s, port=%s)\n", connFd, hbuf, sbuf);
		}

		// Register the new FD to be monitored by epoll
		m_epollEvent.data.fd = connFd;
		// Register for read events and enable edge triggered behavior for the FD.
		m_epollEvent.events = EPOLLIN | EPOLLET;
		epoll_ctl(m_eventPollerFd, EPOLL_CTL_ADD, connFd, &m_epollEvent);

		if (m_watchedSockets.find(connFd) == m_watchedSockets.end())
		{
			CSocket* newSocket = new CSocket();
			std::cout << "EventPoller::HandleNewConnectionEvent - created Socket data on file descriptor : " << connFd << std::endl;
			m_watchedSockets[connFd] = newSocket;
		}
	}

	// handle data when available on a socket.
	void HandlerThread(CSocket* socket)
	{
		std::cout << "Message from the socket is : " << socket->GetNextMessage() << std::endl;
	}

	// read data from the socket.
	void HandleReadEvent(int socketDescriptor)
	{
		// Get the data from the monitored file descriptor
		CSocket* socket = FindSocket(socketDescriptor);
		if (socket)
		{
			std::cout << "EventPoller::HandleReadEvent - hanndle Socket data on file descriptor : " << socketDescriptor << std::endl;
			// Schedule a thread from the pool to process the data from the socket
			m_poolPtr->scheduler(boost::bind(&EventPoller::HandlerThread, this, socket));
		}
	}

	//! \brief main loop of event poller
	void Run()
	{
		// Create the epoll instance by calling epoll_create;
		m_eventPollerFd = epoll_create1(NO_FLAGS);

		// Initialize the epoll structure
		memset(&m_epollEvent, 0, sizeof(struct epoll_event));
		m_epollEvent.events = EPOLLIN | EPOLLET;  // Set the epoll desc for reading and enable the Edge Triggered mode
		m_epollEvent.data.fd = m_listeningSocket; // Set up the initial listening socket in the epoll structure

		// Add the descriptor into the monitoring list
		epoll_ctl(m_eventPollerFd, EPOLL_CTL_ADD, m_listeningSocket, &m_epollEvent);

		std::cout << "In EventPoller::Run - waiting for events ... " << std::endl;
		while (true)
		{
			// Create the buffer for the triggered events
			struct epoll_event events[MAX_EVENTS];

			// Wait until any of the file descriptors which are moniored becomes ready for I/O
			int eventCount = epoll_wait(m_eventPollerFd, events, MAX_EVENTS, BLOCK_INDEFINITELY);
			for (int index = 0; index < eventCount; index++)
			{
				if (events[index].data.fd == m_listeningSocket)
				{
					// We got a new connection. Add the data to the map of monitored CSockets
					HandleNewConnectionEvent();
				}
				else if (events[index].events & EPOLLIN)
				{
					// We got something on a monitored file descriptor. Read data from it.
					HandleReadEvent(events[index].data.fd);
				}
			}
		}
	}

private:
	int m_listeningSocket;
	int m_eventPollerFd;             //! epoller file descriptor.
	struct epoll_event m_epollEvent; //! epoll events.
	//boost::scoped_ptr<boost::asio::thread_pool::pool> m_poolPtr; //! pointer to thread pool
	boost::scoped_ptr<boost::asio::thread_pool> m_poolPtr; //! pointer to thread pool
	std::map<int, CSocket*> m_watchedSockets;
};

class ServerDaemon
{
public:
	ServerDaemon() : m_eventPoller(NULL) {}
	virtual ~ServerDaemon() {}

	bool Start()
	{
		// -------------------------------------------------------------------
		// Here is the code which starts the server in the current main thread
		// -------------------------------------------------------------------
		int listeningSocket = socket(PF_INET, SOCK_STREAM, 0);
		MakeSocketNonblocking(listeningSocket);
		
		struct sockaddr_in serveraddr;
		bzero(&serveraddr, sizeof(serveraddr));
		serveraddr.sin_family = AF_INET;
		std::string local_addr = "127.0.0.1";
		inet_aton(local_addr.c_str(), &(serveraddr.sin_addr));
		serveraddr.sin_port = htons(SERV_PORT);
		bind(listeningSocket, (struct sockaddr*)&serveraddr, sizeof(serveraddr));
		listen(listeningSocket, LISTENQ);

		// ------------------------------------------------------------------
		// Here we have the I/O demultiplexer mechanism which monitors the
		// socket descriptors and call an event handler to process the data
		// which is available on that socket descriptor. 
		// We use here Event Poller from Linux. (we can use select or poll, 
		// they are both available for Windows and Linux).
		// ------------------------------------------------------------------
		m_eventPoller = new EventPoller();
		int nrThreads = 3;
		m_eventPoller->Initialize(listeningSocket, nrThreads);
		if (m_eventPoller != NULL)
		{
			m_eventPoller->Run();
		}
	}

private:
	static const int LISTENQ = 20;
	static const int SERV_PORT = 10012;
	EventPoller * m_eventPoller;

	int MakeSocketNonblocking(int sfd)
	{
		int flags, s;
		flags = fcntl(sfd, F_GETFL, 0);

		flags |= O_NONBLOCK;
		s = fcntl(sfd, F_SETFL, flags);

		return 0;
	}
};

int main(int argc, char* argv[])
{
	ServerDaemon serverApp;
	serverApp.Start();

	return 0;
}

