"use strict";
/*
 * Twinkl Imposter - game server
 * ------------------------------
 * Authoritative multiplayer server. Each player has a STABLE id (sent by their
 * browser and kept in localStorage), so a refresh or a dropped connection
 * reattaches them to the same seat and the same score - one scoreboard per room,
 * one row per person.
 *
 * Flow:  lobby -> clue (2:50) -> vote (1:00) -> results -> (play again / lobby)
 * Scoring: imposter survives the vote => +2 to the imposter(s)
 *          imposter caught            => +1 to each innocent
 */

const http = require("http");
const fs = require("fs");
const path = require("path");
const { Server } = require("socket.io");

const PORT = process.env.PORT || 3000;
const INDEX_FILE = path.join(__dirname, "index.html");

const CLUE_SECONDS = 170; // 2:50
const VOTE_SECONDS = 60;  // 1:00

/* ----------------------------- word packs ----------------------------- */
const PACKS = {
  "Food & Drink": ["Pizza","Sushi","Coffee","Pancakes","Tacos","Ramen","Burger","Ice Cream","Avocado","Spaghetti","Popcorn","Cheese","Mango","Chocolate","Curry","Pretzel","Dumplings","Waffles","Smoothie","Porridge"],
  "Animals": ["Penguin","Elephant","Octopus","Kangaroo","Dolphin","Giraffe","Hedgehog","Owl","Panda","Shark","Sloth","Flamingo","Chameleon","Koala","Otter","Raccoon","Hippo","Narwhal","Meerkat","Platypus"],
  "Places": ["Beach","Airport","Hospital","Library","Casino","Museum","Gym","Zoo","Cinema","Castle","Supermarket","Office","Park","Train Station","Hotel","Stadium","Aquarium","Farm","Lighthouse","Market"],
  "The Office": ["Meeting","Deadline","Spreadsheet","Coffee Machine","Printer","Video Call","Stand-up","Inbox","Whiteboard","Onboarding","Lunch Break","Promotion","Overtime","Brainstorm","Payslip","Appraisal","Water Cooler","Out of Office","Team Lunch","Budget"],
  "Sports": ["Football","Tennis","Swimming","Cycling","Boxing","Golf","Cricket","Yoga","Marathon","Basketball","Surfing","Skiing","Rugby","Climbing","Darts","Badminton","Rowing","Netball","Fencing","Bowling"],
  "Travel": ["Passport","Suitcase","Safari","Cruise","Backpack","Souvenir","Jet Lag","Sunscreen","Hostel","Road Trip","Camping","Snorkelling","Boarding Pass","Postcard","Sightseeing","Beach Towel","Map","Airport Lounge","Guidebook","Duty Free"],
  "Everyday Objects": ["Umbrella","Toothbrush","Scissors","Candle","Mirror","Pillow","Headphones","Wallet","Clock","Ladder","Kettle","Remote","Stapler","Torch","Hairbrush","Notebook","Charger","Sunglasses","Keys","Bucket"]
};
const CATS = Object.keys(PACKS);

/* ----------------------------- helpers ----------------------------- */
function pick(arr){ return arr[Math.floor(Math.random()*arr.length)]; }
function shuffle(arr){ const a=arr.slice(); for(let i=a.length-1;i>0;i--){ const j=Math.floor(Math.random()*(i+1)); [a[i],a[j]]=[a[j],a[i]]; } return a; }
function randCode(rooms){
  const alphabet="ABCDEFGHJKLMNPQRSTUVWXYZ";
  let code;
  do { code=""; for(let i=0;i<4;i++) code+=alphabet[Math.floor(Math.random()*alphabet.length)]; }
  while(rooms[code]);
  return code;
}
function cleanName(n){ return String(n||"").trim().slice(0,18) || "Player"; }
function cleanPid(pid){ pid=String(pid||""); return /^[A-Za-z0-9_-]{6,64}$/.test(pid) ? pid : ("s-"+Math.random().toString(36).slice(2,12)); }

/* ----------------------------- rooms ----------------------------- */
const rooms = {};
const socketRoom = {};   // socketId -> code
const socketPid = {};    // socketId -> pid

function newRoom(code){
  return {
    code, hostPid:null,
    players:new Map(),               // pid -> {pid,name,socketId,connected}
    phase:"lobby",
    settings:{category:"(random)", imposters:1},
    round:null,
    votes:new Map(),                 // voterPid -> targetPid
    scores:{},                       // pid -> points (persists across rounds)
    names:{},                        // pid -> name (persists for scoreboard)
    timer:null,
    phaseEndsAt:null
  };
}
function clearTimer(room){ if(room.timer){ clearTimeout(room.timer); room.timer=null; } }
function connectedPids(room){ return [...room.players.values()].filter(p=>p.connected).map(p=>p.pid); }
function firstConnectedPid(room){ for(const p of room.players.values()) if(p.connected) return p.pid; return null; }

function scoreboard(room){
  const ids = new Set();
  room.players.forEach(p => { if(p.connected || (room.scores[p.pid]||0)>0) ids.add(p.pid); });
  Object.keys(room.scores).forEach(id => { if((room.scores[id]||0)>0) ids.add(id); });
  return [...ids].map(id => ({ id, name: room.names[id] || "Player", points: room.scores[id] || 0 }))
    .sort((a,b)=> b.points - a.points || a.name.localeCompare(b.name));
}

function publicState(room){
  const players = [...room.players.values()].filter(p=>p.connected)
    .map(p => ({ id:p.pid, name:p.name, isHost:p.pid===room.hostPid }));
  const voteCounts = {};
  if(room.phase==="vote" || room.phase==="results"){
    (room.round ? room.round.players : players.map(p=>p.id)).forEach(id => voteCounts[id]=0);
    for(const target of room.votes.values()) if(voteCounts[target]!=null) voteCounts[target]++;
  }
  let result = null;
  if(room.phase==="results" && room.round){
    const nameOf = id => room.names[id] || "Someone";
    result = {
      word: room.round.word,
      category: room.round.category,
      imposters: room.round.imposters.map(nameOf),
      caught: room.round.caught,
      pointsEach: room.round.caught ? 1 : 2,
      winner: room.round.caught ? "group" : "imposter"
    };
  }
  return {
    code: room.code,
    phase: room.phase,
    hostId: room.hostPid,
    category: room.round ? room.round.category : room.settings.category,
    settings: room.settings,
    players,
    voteCounts,
    result,
    scores: scoreboard(room),
    phaseEndsAt: room.phaseEndsAt,
    serverNow: Date.now()
  };
}
function broadcast(io, room){ io.to(room.code).emit("state", publicState(room)); }

function sendCard(io, room, pid){
  const p = room.players.get(pid); if(!p || !room.round) return;
  const role = room.round.cards[pid]; if(!role) return;
  if(role==="imposter") io.to(p.socketId).emit("card", { role:"imposter", category:room.round.category });
  else io.to(p.socketId).emit("card", { role:"word", word:room.round.word, category:room.round.category });
}

function deal(io, room){
  const ids = connectedPids(room);
  if(ids.length < 3) return { error:"Need at least 3 players to start." };
  clearTimer(room);
  const category = room.settings.category==="(random)" ? pick(CATS)
                   : (PACKS[room.settings.category] ? room.settings.category : pick(CATS));
  const word = pick(PACKS[category]);
  const nImp = Math.min(Math.max(1, parseInt(room.settings.imposters,10)||1), ids.length-2);
  const shuffled = shuffle(ids);
  const imposters = shuffled.slice(0, nImp);
  const cards = {};
  ids.forEach(id => { cards[id] = imposters.includes(id) ? "imposter" : "word"; });

  room.round = { category, word, cards, imposters, players: ids, scored:false, caught:false };
  room.votes = new Map();
  room.phase = "clue";
  room.phaseEndsAt = Date.now() + CLUE_SECONDS*1000;
  room.timer = setTimeout(() => toVote(io, room), CLUE_SECONDS*1000);

  ids.forEach(id => sendCard(io, room, id));
  return {};
}

function toVote(io, room){
  if(!room.round || room.phase==="lobby" || room.phase==="vote" || room.phase==="results") return;
  clearTimer(room);
  room.phase = "vote";
  room.phaseEndsAt = Date.now() + VOTE_SECONDS*1000;
  room.timer = setTimeout(() => toResults(io, room), VOTE_SECONDS*1000);
  broadcast(io, room);
}

function toResults(io, room){
  if(!room.round || room.phase==="results") return;
  clearTimer(room);
  const vc = {};
  room.round.players.forEach(id => vc[id]=0);
  for(const t of room.votes.values()) if(vc[t]!=null) vc[t]++;
  let top=null, topN=-1, tie=false;
  for(const [id,n] of Object.entries(vc)){
    if(n>topN){ top=id; topN=n; tie=false; }
    else if(n===topN && n>0){ tie=true; }
  }
  const caught = !!top && topN>0 && !tie && room.round.imposters.includes(top);
  room.round.caught = caught;
  if(!room.round.scored){
    room.round.scored = true;
    if(caught){
      room.round.players.forEach(id => { if(!room.round.imposters.includes(id)) room.scores[id] = (room.scores[id]||0) + 1; });
    } else {
      room.round.imposters.forEach(id => { room.scores[id] = (room.scores[id]||0) + 2; });
    }
  }
  room.phase = "results";
  room.phaseEndsAt = null;
  broadcast(io, room);
}

function toLobby(io, room){
  clearTimer(room);
  room.phase = "lobby";
  room.round = null;
  room.votes = new Map();
  room.phaseEndsAt = null;
  broadcast(io, room);
}

/* ----------------------------- page server ----------------------------- */
const server = http.createServer((req, res) => {
  const url = req.url.split("?")[0];
  if(url === "/health"){ res.writeHead(200,{ "Content-Type":"text/plain" }); return res.end("ok"); }
  fs.readFile(INDEX_FILE, (err, data) => {
    if(err){ res.writeHead(404,{ "Content-Type":"text/plain" }); return res.end("Not found"); }
    res.writeHead(200, { "Content-Type":"text/html; charset=utf-8" });
    res.end(data);
  });
});

/* ----------------------------- socket.io ----------------------------- */
const io = new Server(server, { cors:{ origin:"*" } });

io.on("connection", (socket) => {
  function roomOf(){ const c=socketRoom[socket.id]; return c?rooms[c]:null; }
  function myPid(){ return socketPid[socket.id]; }
  function isHost(room){ return room && room.hostPid === myPid(); }

  socket.on("create", ({ name, pid } = {}) => {
    const code = randCode(rooms);
    const room = newRoom(code);
    rooms[code] = room;
    joinRoom(room, name, pid);
  });

  socket.on("join", ({ code, name, pid } = {}) => {
    code = String(code||"").toUpperCase().replace(/[^A-Z]/g,"").slice(0,4);
    const room = rooms[code];
    if(!room){ socket.emit("errorMsg", { msg:"No room with that code. Check it and try again." }); return; }
    joinRoom(room, name, pid);
  });

  function joinRoom(room, name, pid){
    pid = cleanPid(pid);
    const nm = cleanName(name);
    socket.join(room.code);
    socketRoom[socket.id] = room.code;
    socketPid[socket.id] = pid;
    let p = room.players.get(pid);
    if(p){ p.socketId = socket.id; p.name = nm; p.connected = true; }
    else { p = { pid, name:nm, socketId:socket.id, connected:true }; room.players.set(pid, p); }
    room.names[pid] = nm;
    if(!room.hostPid || !(room.players.get(room.hostPid) && room.players.get(room.hostPid).connected)){
      room.hostPid = pid;
    }
    socket.emit("joined", { id: pid, code: room.code, name: nm });
    // resume: if a round is live and this player is in it, resend their card
    if((room.phase==="clue" || room.phase==="vote") && room.round && room.round.cards[pid]){
      sendCard(io, room, pid);
    }
    broadcast(io, room);
  }

  socket.on("settings", ({ category, imposters } = {}) => {
    const room = roomOf(); if(!isHost(room)) return;
    if(typeof category === "string") room.settings.category = category;
    if(imposters!=null) room.settings.imposters = Math.max(1, Math.min(2, parseInt(imposters,10)||1));
    broadcast(io, room);
  });

  socket.on("start", ({ category, imposters } = {}) => {
    const room = roomOf(); if(!isHost(room)) return;
    if(typeof category === "string") room.settings.category = category;
    if(imposters!=null) room.settings.imposters = Math.max(1, Math.min(2, parseInt(imposters,10)||1));
    const r = deal(io, room);
    if(r.error){ socket.emit("errorMsg", { msg:r.error }); return; }
    broadcast(io, room);
  });

  socket.on("startVote", () => {
    const room = roomOf(); if(!isHost(room) || room.phase!=="clue") return;
    toVote(io, room);
  });

  socket.on("vote", ({ target } = {}) => {
    const room = roomOf(); if(!room || room.phase!=="vote") return;
    const voter = myPid();
    if(!room.round || !room.round.players.includes(voter)) return;
    if(!room.round.players.includes(target)) return;
    room.votes.set(voter, target);
    const present = room.round.players.filter(id => { const p=room.players.get(id); return p && p.connected; });
    if(present.length && present.every(id => room.votes.has(id))){ toResults(io, room); return; }
    broadcast(io, room);
  });

  socket.on("reveal", () => {
    const room = roomOf(); if(!isHost(room) || room.phase!=="vote") return;
    toResults(io, room);
  });

  socket.on("again", () => {
    const room = roomOf(); if(!isHost(room)) return;
    const r = deal(io, room);
    if(r.error){ socket.emit("errorMsg", { msg:r.error }); return; }
    broadcast(io, room);
  });

  socket.on("lobby", () => {
    const room = roomOf(); if(!isHost(room)) return;
    toLobby(io, room);
  });

  socket.on("disconnect", () => {
    const room = roomOf();
    const pid = myPid();
    delete socketRoom[socket.id];
    delete socketPid[socket.id];
    if(!room) return;
    const p = room.players.get(pid);
    if(p && p.socketId === socket.id){ p.connected = false; } // keep seat + score for rejoin
    if(connectedPids(room).length === 0){ clearTimer(room); delete rooms[room.code]; return; }
    if(room.hostPid === pid){ room.hostPid = firstConnectedPid(room); }
    broadcast(io, room);
  });
});

server.listen(PORT, () => { console.log("Twinkl Imposter running on port " + PORT); });
