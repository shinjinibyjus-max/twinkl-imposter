"use strict";
/*
 * Twinkl Imposter - game server
 * ------------------------------
 * A tiny, dependency-light multiplayer server. It holds all game rooms in
 * memory and is the single source of truth: it deals the words and sends each
 * player ONLY their own card over their private socket, so the imposter's
 * identity is never exposed to anyone else's device.
 */

const http = require("http");
const fs = require("fs");
const path = require("path");
const { Server } = require("socket.io");

const PORT = process.env.PORT || 3000;
const INDEX_FILE = path.join(__dirname, "index.html");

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

/* ----------------------------- rooms ----------------------------- */
/* rooms[code] = {
 *   code, hostId,
 *   players: Map(socketId -> {id, name}),
 *   phase: 'lobby'|'reveal'|'vote'|'results',
 *   settings: {category, imposters},
 *   round: {category, word, cards:{id:'word'|'imposter'}, imposters:[id], players:[id]} | null,
 *   votes: Map(voterId -> targetId)
 * } */
const rooms = {};
const socketRoom = {};   // socketId -> code

function newRoom(code){
  return { code, hostId:null, players:new Map(), phase:"lobby",
           settings:{category:"(random)", imposters:1}, round:null, votes:new Map() };
}

function publicState(room){
  const players = [...room.players.values()].map(p => ({ id:p.id, name:p.name, isHost:p.id===room.hostId }));
  const voteCounts = {};
  if(room.phase==="vote" || room.phase==="results"){
    players.forEach(p => voteCounts[p.id]=0);
    for(const target of room.votes.values()) if(voteCounts[target]!=null) voteCounts[target]++;
  }
  let result = null;
  if(room.phase==="results" && room.round){
    let top=null, topN=-1, tie=false;
    for(const [id,n] of Object.entries(voteCounts)){
      if(n>topN){ top=id; topN=n; tie=false; }
      else if(n===topN && n>0){ tie=true; }
    }
    const caught = !!top && topN>0 && !tie && room.round.imposters.includes(top);
    const nameOf = id => { const p=room.players.get(id); return p?p.name:"Someone"; };
    result = {
      word: room.round.word,
      category: room.round.category,
      imposters: room.round.imposters.map(nameOf),
      caught
    };
  }
  return {
    code: room.code,
    phase: room.phase,
    hostId: room.hostId,
    category: room.round ? room.round.category : room.settings.category,
    settings: room.settings,
    players,
    voteCounts,
    result
  };
}

function broadcast(io, room){ io.to(room.code).emit("state", publicState(room)); }

function dealRound(io, room){
  const ids = [...room.players.keys()];
  if(ids.length < 3) return { error:"Need at least 3 players to start." };
  const category = room.settings.category==="(random)" ? pick(CATS)
                   : (PACKS[room.settings.category] ? room.settings.category : pick(CATS));
  const word = pick(PACKS[category]);
  const nImp = Math.min(Math.max(1, parseInt(room.settings.imposters,10)||1), ids.length-2);
  const shuffled = shuffle(ids);
  const imposters = shuffled.slice(0, nImp);
  const cards = {};
  ids.forEach(id => { cards[id] = imposters.includes(id) ? "imposter" : "word"; });

  room.round = { category, word, cards, imposters, players: ids };
  room.phase = "reveal";
  room.votes = new Map();

  // send each player their own card privately
  for(const id of ids){
    if(cards[id]==="imposter") io.to(id).emit("card", { role:"imposter", category });
    else io.to(id).emit("card", { role:"word", word, category });
  }
  return {};
}

/* ----------------------------- page server ----------------------------- */
/* socket.io handles /socket.io/* itself; every other request serves the game page. */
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
  function isHost(room){ return room && room.hostId === socket.id; }

  socket.on("create", ({ name } = {}) => {
    const code = randCode(rooms);
    const room = newRoom(code);
    rooms[code] = room;
    joinRoom(room, name);
  });

  socket.on("join", ({ code, name } = {}) => {
    code = String(code||"").toUpperCase().replace(/[^A-Z]/g,"").slice(0,4);
    const room = rooms[code];
    if(!room){ socket.emit("errorMsg", { msg:"No room with that code. Check it and try again." }); return; }
    joinRoom(room, name);
  });

  function joinRoom(room, name){
    socket.join(room.code);
    socketRoom[socket.id] = room.code;
    room.players.set(socket.id, { id: socket.id, name: cleanName(name) });
    if(!room.hostId) room.hostId = socket.id;
    socket.emit("joined", { id: socket.id, code: room.code, name: cleanName(name) });
    // if a round is already running, let late joiner know they wait for next round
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
    const r = dealRound(io, room);
    if(r.error){ socket.emit("errorMsg", { msg:r.error }); return; }
    broadcast(io, room);
  });

  socket.on("startVote", () => {
    const room = roomOf(); if(!isHost(room) || !room.round) return;
    room.phase = "vote";
    broadcast(io, room);
  });

  socket.on("vote", ({ target } = {}) => {
    const room = roomOf(); if(!room || room.phase!=="vote") return;
    if(!room.players.has(target)) return;
    room.votes.set(socket.id, target);
    broadcast(io, room);
  });

  socket.on("reveal", () => {
    const room = roomOf(); if(!isHost(room) || !room.round) return;
    room.phase = "results";
    broadcast(io, room);
  });

  socket.on("again", () => {
    const room = roomOf(); if(!isHost(room)) return;
    const r = dealRound(io, room);
    if(r.error){ socket.emit("errorMsg", { msg:r.error }); return; }
    broadcast(io, room);
  });

  socket.on("lobby", () => {
    const room = roomOf(); if(!isHost(room)) return;
    room.phase = "lobby"; room.round = null; room.votes = new Map();
    broadcast(io, room);
  });

  socket.on("disconnect", () => {
    const room = roomOf(); if(!room) return;
    delete socketRoom[socket.id];
    room.players.delete(socket.id);
    room.votes.delete(socket.id);
    if(room.players.size === 0){ delete rooms[room.code]; return; }
    if(room.hostId === socket.id){ room.hostId = room.players.keys().next().value; }
    broadcast(io, room);
  });
});

server.listen(PORT, () => {
  console.log("Twinkl Imposter running on port " + PORT);
});
