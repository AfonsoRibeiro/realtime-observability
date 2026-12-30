# Sends messages without a service to the error topic.
if .service == null then error("service is missing") else empty end
