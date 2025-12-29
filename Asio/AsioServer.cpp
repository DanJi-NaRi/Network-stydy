#include <boost/asio.hpp>
#include <iostream>
#include <memory>
#include <set>
#include <queue>

using boost::asio::ip::tcp;

class Session;
class Server;


class Server
{
public:
	Server(boost::asio::io_context& io, uint16_t port)
		: m_Acceptor(io, tcp::endpoint(tcp::v4(), port))
	{
		DoAccept();
	}

	void Join(std::shared_ptr<Session> session);

	void Erase(std::shared_ptr<Session> session);

	void BroadCast(const std::string& message);

private:
	void DoAccept();

	tcp::acceptor m_Acceptor;
	std::set<std::shared_ptr<Session>> m_Sessions;
};

class Session : public std::enable_shared_from_this<Session>
{
public:
	Session(tcp::socket socket)
		: m_Socket(std::move(socket))
	{
	}

	void Start(Server* server)
	{
		m_server = server;
		m_server->Join(shared_from_this());
		DoRead();

	}

	void Deliver(std::string msg)
	{
		bool start_write = m_SendQ.empty();
		m_SendQ.push_back(std::move(msg));
		if (start_write) DoWriteFromQueue();
	}

	void DoWriteFromQueue()
	{
		auto self = shared_from_this();
		boost::asio::async_write(
			m_Socket,
			boost::asio::buffer(m_SendQ.front()),
			[this, self](boost::system::error_code ec, std::size_t)
			{
				if (ec) { m_server->Erase(self); return; }
				m_SendQ.pop_front();
				if (!m_SendQ.empty()) DoWriteFromQueue();
			});
	}

private:
	void DoRead()
	{
		auto self = shared_from_this();
		m_Socket.async_read_some(
			boost::asio::buffer(m_Data),
			[this, self](boost::system::error_code ec, std::size_t length)
			{
				if (!ec)
				{
					std::string msg(m_Data, m_Data + length);
					m_server->BroadCast(msg);

					DoRead();

				}
				else
				{
					m_server->Erase(self);
					// Client disconnected
				}
			}
		);
	}

	void DoWrite(std::size_t length)
	{
		auto self = shared_from_this();
		boost::asio::async_write(
			m_Socket,
			boost::asio::buffer(m_Data, length),
			[this, self](boost::system::error_code ec, std::size_t /*len*/)
			{
				if (!ec)
				{
					DoRead(); // 계속 읽기
				}
			}
		);
	}




	Server* m_server;
	tcp::socket m_Socket;
	char m_Data[1024];
	std::deque<std::string> m_SendQ;
	bool m_Writing = false;
};



void Server::Join(std::shared_ptr<Session> session) 
{
	m_Sessions.insert(session);
} // 세션 등록

void Server::Erase(std::shared_ptr<Session> session)
{
	m_Sessions.erase(session);
} // 세션 제거

void Server::BroadCast(const std::string& message)
{
	for (auto& session : m_Sessions)
	{
		session->Deliver(message);
	}
} // 모든 세션에 메시지 전달

void Server::DoAccept()
{
	m_Acceptor.async_accept( // 이벤트 등록임 >> 계속 돌고있지 않고 클라이언트가 접속할 때까지 행동안함
		[this](boost::system::error_code ec, tcp::socket socket)
		{
			if (!ec)
			{
				std::make_shared<Session>(std::move(socket))->Start(this);
			}

			DoAccept(); // 계속 accept
		}
	);
}


int main()
{
	try
	{
		boost::asio::io_context io;
		Server server(io, 7777);

		std::cout << "[Async Echo] Server listening on port 7777...\n";
		io.run(); // 이벤트 루프 시작
	}
	catch (const std::exception& e)
	{
		std::cerr << "Fatal error: " << e.what() << "\n";
	}
}
