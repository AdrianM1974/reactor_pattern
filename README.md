Compile and link with:
g++ -std=c++1y ReactorPattern.cpp -lboost_thread -lboost_system -lpthread

Start the server:
./a.out
It will start listening on port 10012.

Testing the serveer:
- from other terminals run this command: 
    nc 127.0.0.1 10012 
- it will connect to the server and if you keep pressing Enter it will just simulate some
  activity on the opened connection and the server will just read and display messages 
  from the CSocket class.
  
Notes:
1. nc - comes from 'netcat' utility tool on Linux
2. I used Ubuntu 14.04 LTS.

NOTEs: 
 - this version is quite old and the functionality provided by boost thread_pool has to be updated.
