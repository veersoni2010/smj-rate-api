#!/bin/sh
# Start MiroTalk (SMJ Connect) on 3001 + Go front/rate API on $PORT.
# Secrets come from Render env only: JWT_KEY (required), API_KEY_SECRET.
set -e
cd /mirotalk
# Apply env overrides into MiroTalk .env (values never baked into image)
apply() {
  key="$1"; val="$2"
  if [ -n "$val" ]; then
    sed -i "s|^${key}=.*|${key}=${val}|" .env
  fi
}
apply JWT_KEY "$JWT_KEY"
apply API_KEY_SECRET "$API_KEY_SECRET"
apply OG_URL "https://smj-rate-api.onrender.com"
apply SURVEY_ENABLED "false"
apply STATS_ENABLED "false"
# TURN: only if Veer provides own Metered/OpenRelay credentials via env
apply TURN_SERVER_URL "$TURN_SERVER_URL"
apply TURN_SERVER_USERNAME "$TURN_SERVER_USERNAME"
apply TURN_SERVER_CREDENTIAL "$TURN_SERVER_CREDENTIAL"
if [ -z "$JWT_KEY" ]; then
  echo "WARNING: JWT_KEY env not set - MiroTalk will not start; rate API still runs"
fi
PORT=3001 HOST='' node app/src/server.js &
MIRO_PID=$!
# Rate API must stay up even if MiroTalk dies: restart MiroTalk in background
( while true; do wait $MIRO_PID; echo "MiroTalk exited, restarting in 5s"; sleep 5; PORT=3001 node app/src/server.js & MIRO_PID=$!; done ) &
exec /smj-api
