FROM rabbitmq:3.11-management

# Enable STOMP, over TCP and WebSocket, and ensure management is available at build time so runtime starts quickly.
RUN rabbitmq-plugins enable --offline rabbitmq_stomp rabbitmq_web_stomp rabbitmq_management

COPY 20-web-stomp.conf /etc/rabbitmq/conf.d/

EXPOSE 5672 15672 15674 61613

# Use the upstream entrypoint which starts rabbitmq-server
CMD ["rabbitmq-server"]
