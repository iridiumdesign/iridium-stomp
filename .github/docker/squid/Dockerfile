FROM ubuntu/squid:latest

COPY squid.conf /etc/squid/squid.conf

# The one account port 3128 lets in. For tests only.
RUN printf 'proxyuser:%s\n' "$(openssl passwd -apr1 proxypass)" > /etc/squid/passwd

EXPOSE 3128 3129
