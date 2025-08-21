import type { Express } from "express";
import { createServer, type Server } from "http";
import { WebSocketServer, WebSocket } from "ws";
import { storage } from "./storage";
import { insertMessageSchema, insertUserSchema } from "@shared/schema";
import { z } from "zod";
import multer from "multer";
import path from "path";
import fs from "fs";
import { GoogleGenAI, Modality } from "@google/genai";

interface ClientInfo {
  userId?: string;
  ws: WebSocket;
}

// Configure multer for file uploads
const uploadDir = path.join(process.cwd(), 'public', 'uploads');
if (!fs.existsSync(uploadDir)) {
  fs.mkdirSync(uploadDir, { recursive: true });
}

// Configure directory for generated images
const generatedImagesDir = path.join(process.cwd(), 'public', 'generated-images');
if (!fs.existsSync(generatedImagesDir)) {
  fs.mkdirSync(generatedImagesDir, { recursive: true });
}

// Initialize Google Gen AI
const genAI = new GoogleGenAI({ apiKey: process.env.GEMINI_API_KEY || '' });

const storage_multer = multer.diskStorage({
  destination: (req, file, cb) => {
    cb(null, uploadDir);
  },
  filename: (req, file, cb) => {
    const uniqueSuffix = Date.now() + '-' + Math.round(Math.random() * 1E9);
    cb(null, file.fieldname + '-' + uniqueSuffix + path.extname(file.originalname));
  }
});

const upload = multer({ 
  storage: storage_multer,
  limits: {
    fileSize: 50 * 1024 * 1024 // 50MB limit
  },
  fileFilter: (req, file, cb) => {
    // Allow images, videos, audio, documents
    const allowedTypes = /jpeg|jpg|png|gif|webp|mp4|mov|avi|mp3|wav|pdf|doc|docx|txt|zip|rar/;
    const extname = allowedTypes.test(path.extname(file.originalname).toLowerCase());
    const mimetype = allowedTypes.test(file.mimetype);
    
    if (extname && mimetype) {
      return cb(null, true);
    } else {
      cb(new Error('Unsupported file type'));
    }
  }
});

export async function registerRoutes(app: Express): Promise<Server> {
  const httpServer = createServer(app);
  const wss = new WebSocketServer({ server: httpServer, path: '/ws' });
  
  const clients = new Map<WebSocket, ClientInfo>();

  // File upload endpoint
  app.post("/api/upload", upload.array('files', 10), (req, res) => {
    try {
      if (!req.files || !Array.isArray(req.files)) {
        return res.status(400).json({ error: "No files uploaded" });
      }

      const fileInfos = req.files.map(file => ({
        filename: file.filename,
        originalName: file.originalname,
        size: file.size,
        mimetype: file.mimetype,
        url: `/uploads/${file.filename}`
      }));

      res.json({ files: fileInfos });
    } catch (error) {
      res.status(500).json({ error: "File upload failed" });
    }
  });

  // API Routes
  app.get("/api/users", async (req, res) => {
    try {
      const users = await storage.getAllUsers();
      res.json(users);
    } catch (error) {
      res.status(500).json({ error: "Failed to fetch users" });
    }
  });

  app.post("/api/users", async (req, res) => {
    try {
      const userData = insertUserSchema.parse(req.body);
      const user = await storage.createUser(userData);
      res.json(user);
    } catch (error) {
      res.status(500).json({ error: "Failed to create user" });
    }
  });

  app.delete("/api/clear", async (req, res) => {
    try {
      await storage.clearAll();
      res.json({ message: "All data cleared" });
    } catch (error) {
      res.status(500).json({ error: "Failed to clear data" });
    }
  });

  app.get("/api/messages", async (req, res) => {
    try {
      const limit = req.query.limit ? parseInt(req.query.limit as string) : 50;
      const chatType = (req.query.chatType as string) || "general";
      const userId = req.query.userId as string;
      const messages = await storage.getMessages(limit, chatType, userId);
      res.json(messages);
    } catch (error) {
      res.status(500).json({ error: "Failed to fetch messages" });
    }
  });

  app.post("/api/messages", async (req, res) => {
    try {
      const messageData = insertMessageSchema.parse(req.body);
      const isAiActive = req.body.isAiActive !== false; // Default to true for backwards compatibility
      const chatType = messageData.chatType || "general";
      const message = await storage.createMessage(messageData);
      
      const messageWithUser = {
        ...message,
        user: message.userId ? await storage.getUser(message.userId) : undefined,
      };

      // Broadcast user message to all clients immediately
      broadcast({
        type: "message",
        data: messageWithUser,
      });

      // Return HTTP response immediately so UI updates
      res.json(messageWithUser);

      // Determine if AI should respond based on chat type and activation status
      const shouldCallAI = !messageData.isAI && (
        (chatType === "private") || // Always respond in private chats
        (chatType === "general" && isAiActive) // Respond in general chat only if AI is active
      );
      
      // Process AI response asynchronously after sending HTTP response
      if (shouldCallAI) {
        setImmediate(async () => {
          try {
            await callQwenAPI(messageData.content, messageData.chatType || 'general', messageData.privateChatUserId || undefined);
          } catch (aiError) {
            console.error("Error generating AI response:", aiError);
          }
        });
      }
    } catch (error) {
      console.error("Error creating message:", error);
      res.status(500).json({ error: "Failed to create message" });
    }
  });

  // WebSocket handling
  wss.on('connection', (ws) => {
    clients.set(ws, { ws });

    ws.on('message', async (data) => {
      try {
        const message = JSON.parse(data.toString());
        const clientInfo = clients.get(ws);

        switch (message.type) {
          case 'auth':
            if (clientInfo) {
              clientInfo.userId = message.userId;
              await storage.updateUserOnlineStatus(message.userId, true);
              
              // Broadcast user online status
              broadcast({
                type: "user_status",
                data: { userId: message.userId, isOnline: true },
              });
            }
            break;

          case 'typing':
            if (clientInfo?.userId) {
              await storage.updateMessageTyping(clientInfo.userId, message.isTyping);
              
              // Broadcast typing status to other clients
              broadcastToOthers(ws, {
                type: "typing",
                data: { 
                  userId: clientInfo.userId, 
                  isTyping: message.isTyping,
                  user: await storage.getUser(clientInfo.userId)
                },
              });
            }
            break;
        }
      } catch (error) {
        console.error("WebSocket message error:", error);
      }
    });

    ws.on('close', async () => {
      const clientInfo = clients.get(ws);
      if (clientInfo?.userId) {
        await storage.updateUserOnlineStatus(clientInfo.userId, false);
        
        // Broadcast user offline status
        broadcast({
          type: "user_status",
          data: { userId: clientInfo.userId, isOnline: false },
        });
      }
      clients.delete(ws);
    });
  });

  function broadcast(message: any) {
    clients.forEach((clientInfo) => {
      if (clientInfo.ws.readyState === WebSocket.OPEN) {
        clientInfo.ws.send(JSON.stringify(message));
      }
    });
  }

  function broadcastToOthers(sender: WebSocket, message: any) {
    clients.forEach((clientInfo, ws) => {
      if (ws !== sender && clientInfo.ws.readyState === WebSocket.OPEN) {
        clientInfo.ws.send(JSON.stringify(message));
      }
    });
  }

  async function callQwenAPI(prompt: string, chatType?: string, privateChatUserId?: string): Promise<string> {
    try {
      // Clean the prompt by removing @ai mentions first
      const cleanPrompt = prompt.replace(/@ai\s*/gi, '').trim();
      
      // Check if this is an image generation request
      if (isImageRequest(cleanPrompt)) {
        console.log('🎨 Image generation request detected');
        // Call image generation function asynchronously
        generateImageWithGemini(cleanPrompt, chatType, privateChatUserId);
        return 'Начинаю генерировать изображение... 🎨';
      }

      // Check if this is an image editing request
      if (isImageEditRequest(cleanPrompt)) {
        console.log('✏️ Image editing request detected');
        // Find the last image to edit
        const lastImageUrl = await getLastImageFromMessages(chatType || 'general', privateChatUserId);
        
        if (lastImageUrl) {
          console.log(`🖼️ Found image to edit: ${lastImageUrl}`);
          // Call image editing function asynchronously
          editImageWithGemini(cleanPrompt, lastImageUrl, chatType, privateChatUserId);
          return 'Редактирую изображение... ✏️';
        } else {
          console.log('❌ No image found for editing');
          return 'Я не нашел изображений для редактирования в недавних сообщениях. Пожалуйста, сначала создайте или загрузите изображение, а затем попросите меня его отредактировать.';
        }
      }
      
      const apiKey = process.env.OPENROUTER_API_KEY || "";
      const modelName = 'qwen/qwen3-235b-a22b:free';
      
      console.log(`🤖 AI Request: Using model ${modelName}`);
      console.log(`🤖 User prompt: "${cleanPrompt}"`);
      
      if (!apiKey) {
        return "Извините, но я не настроен для ответов прямо сейчас. Пожалуйста, обратитесь к администратору по поводу конфигурации API ключа.";
      }

      
      const response = await fetch('https://openrouter.ai/api/v1/chat/completions', {
        method: 'POST',
        headers: {
          'Authorization': `Bearer ${apiKey}`,
          'Content-Type': 'application/json',
          'HTTP-Referer': 'http://localhost:5000',
          'X-Title': 'BMGBRAND Chat'
        },
        body: JSON.stringify({
          model: 'qwen/qwen3-235b-a22b:free',
          messages: [
            {
              role: 'system',
              content: 'Вы - Booomerangs AI, полезный помощник, интегрированный в приложение командного чата BMGBRAND Chat. Предоставляйте краткие, профессиональные ответы, подходящие для рабочей среды. Отвечайте кратко и по существу, если не просят подробных объяснений. Отвечайте на русском языке.'
            },
            {
              role: 'user',
              content: cleanPrompt
            }
          ],
          max_tokens: 300,
          temperature: 0.6,
          stream: true
        })
      });

      if (!response.ok) {
        const errorText = await response.text();
        console.error(`OpenRouter API error: ${response.status} - ${errorText}`);
        throw new Error(`OpenRouter API error: ${response.status}`);
      }

      console.log(`📥 Response status: ${response.status}`);
      console.log(`📥 Content-Type: ${response.headers.get('content-type')}`);
      
      // Create AI message placeholder first
      const aiMessage = await storage.createMessage({
        content: '',
        userId: undefined,
        isAI: true,
        isTyping: false,
        chatType: chatType || 'general',
        privateChatUserId: privateChatUserId,
      });

      // Broadcast empty AI message first
      broadcast({
        type: "message",
        data: {
          ...aiMessage,
          user: undefined,
        },
      });

      // Handle streaming response
      if (!response.body) {
        console.error('❌ No response body');
        throw new Error('No response body');
      }

      const reader = response.body.getReader();
      const decoder = new TextDecoder();
      let fullResponse = '';
      let chunkCount = 0;

      console.log(`📡 Starting to read streaming response...`);

      try {
        while (true) {
          const { done, value } = await reader.read();
          
          if (done) {
            console.log(`✅ Stream completed. Total chunks: ${chunkCount}`);
            break;
          }

          chunkCount++;
          const chunk = decoder.decode(value, { stream: true });
          const lines = chunk.split('\n').filter(line => line.trim() !== '');

          for (const line of lines) {
            if (line.startsWith('data: ')) {
              const jsonStr = line.slice(6);
              
              if (jsonStr === '[DONE]') {
                continue;
              }

              try {
                const data = JSON.parse(jsonStr);
                const content = data.choices?.[0]?.delta?.content || '';
                
                if (content) {
                  fullResponse += content;
                  
                  // Update message in storage
                  await storage.updateMessage(aiMessage.id, { content: fullResponse });
                  
                  // Broadcast updated message
                  broadcast({
                    type: "message_update",
                    data: {
                      id: aiMessage.id,
                      content: fullResponse,
                      isComplete: false
                    },
                  });
                }
              } catch (parseError) {
                console.error('❌ Error parsing streaming data:', parseError);
              }
            }
          }
        }
      } finally {
        reader.releaseLock();
      }

      // Final broadcast with complete message
      broadcast({
        type: "message_update",
        data: {
          id: aiMessage.id,
          content: fullResponse,
          isComplete: true
        },
      });

      console.log(`🎯 Final AI Response (${modelName}): "${fullResponse}"`);
      return fullResponse;

    } catch (error) {
      console.error("🚨 OpenRouter API error:", error);
      return "У меня сейчас технические трудности. Попробуйте через момент, или свяжитесь с командой напрямую, если это срочно.";
    }
  }

  // Function to detect image generation requests
  function isImageRequest(prompt: string): boolean {
    const imageKeywords = [
      // Русские команды
      'создай изображение', 'создай изображения', 'сгенерируй изображение', 'сгенерируй изображения', 'нарисуй', 'создай картинку', 'создай картинки',
      'сделай изображение', 'покажи картинку', 'визуализируй', 'изобрази',
      'создай фото', 'нарисуй мне', 'создай арт', 'сгенерируй картинку',
      'покажи как выглядит', 'сделай рисунок', 'создай дизайн', 'нарисуй картинку',
      // English commands
      'generate image', 'create image', 'draw', 'make picture', 
      'show me image', 'visualize', 'create art', 'design',
      'illustrate', 'render', 'make drawing', 'create photo'
    ];
    
    const lowerPrompt = prompt.toLowerCase();
    console.log(`🔍 Checking if "${lowerPrompt}" is image request...`);
    const isMatch = imageKeywords.some(keyword => lowerPrompt.includes(keyword.toLowerCase()));
    console.log(`🔍 Image request detected: ${isMatch}`);
    return isMatch;
  }

  // Function to detect image editing requests
  function isImageEditRequest(prompt: string): boolean {
    const editKeywords = [
      // Русские команды редактирования
      'измени', 'поменяй', 'замени', 'добавь', 'убери', 'удали',
      'сделай', 'покрась', 'перекрась', 'изменить цвет', 'изменить размер',
      'отредактируй', 'исправь', 'улучши', 'модифицируй',
      'сделай больше', 'сделай меньше', 'поверни', 'переверни',
      // English commands
      'edit', 'change', 'modify', 'add', 'remove', 'delete',
      'make', 'color', 'recolor', 'change color', 'resize',
      'fix', 'improve', 'adjust', 'transform'
    ];
    
    const lowerPrompt = prompt.toLowerCase();
    console.log(`🔍 Checking if "${lowerPrompt}" is image edit request...`);
    const isMatch = editKeywords.some(keyword => lowerPrompt.includes(keyword.toLowerCase()));
    console.log(`🔍 Image edit request detected: ${isMatch}`);
    return isMatch;
  }

  // Function to find the last image in messages
  async function getLastImageFromMessages(chatType: string = 'general', privateChatUserId?: string): Promise<string | null> {
    try {
      const messages = await storage.getMessages(chatType, privateChatUserId);
      
      // Find the most recent message with image attachments
      for (let i = messages.length - 1; i >= 0; i--) {
        const message = messages[i];
        if (message.attachments && message.attachments.length > 0) {
          for (const attachment of message.attachments) {
            if (attachment.includes('/generated-images/') || attachment.includes('/uploads/')) {
              console.log(`🖼️ Found last image: ${attachment}`);
              return attachment;
            }
          }
        }
      }
      
      console.log('❌ No images found in recent messages');
      return null;
    } catch (error) {
      console.error('❌ Error finding last image:', error);
      return null;
    }
  }

  // Function to edit image using Google Gemini
  async function editImageWithGemini(prompt: string, imageUrl: string, chatType?: string, privateChatUserId?: string): Promise<void> {
    try {
      const apiKey = process.env.GEMINI_API_KEY || "";
      
      if (!apiKey) {
        console.error('❌ GEMINI_API_KEY not found');
        
        const errorMessage = await storage.createMessage({
          content: 'Извините, но редактирование изображений сейчас недоступно. Обратитесь к администратору для настройки API ключа Gemini.',
          userId: undefined,
          isAI: true,
          isTyping: false,
          chatType: chatType || 'general',
          privateChatUserId: privateChatUserId,
        });
        
        broadcast({
          type: "message",
          data: { ...errorMessage, user: undefined },
        });
        return;
      }

      console.log(`✏️ Editing image with Gemini: "${prompt}" for image: ${imageUrl}`);
      
      const aiMessage = await storage.createMessage({
        content: '✏️ Редактирую изображение...',
        userId: undefined,
        isAI: true,
        isTyping: false,
        chatType: chatType || 'general',
        privateChatUserId: privateChatUserId,
      });

      broadcast({
        type: "message",
        data: { ...aiMessage, user: undefined },
      });

      // Read the image file and convert to base64
      const imagePath = path.join(process.cwd(), 'public', imageUrl.replace(/^\//, ''));
      console.log(`📂 Reading image from: ${imagePath}`);
      
      if (!fs.existsSync(imagePath)) {
        throw new Error(`Image file not found: ${imagePath}`);
      }
      
      const imageBuffer = fs.readFileSync(imagePath);
      const imageBase64 = imageBuffer.toString('base64');
      
      // Generate edited image using Gemini with original image as context
      const result = await genAI.models.generateContent({
        model: "gemini-2.0-flash-preview-image-generation",
        contents: [{
          role: "user",
          parts: [
            { text: prompt },
            {
              inlineData: {
                data: imageBase64,
                mimeType: "image/png"
              }
            }
          ]
        }],
        config: {
          responseModalities: [Modality.TEXT, Modality.IMAGE]
        }
      });

      console.log('📥 Gemini edit response received');
      
      const candidates = result.candidates;
      if (!candidates || candidates.length === 0) {
        throw new Error('No candidates returned from Gemini');
      }

      const content = candidates[0].content;
      if (!content || !content.parts) {
        throw new Error('No content parts in response');
      }

      const generatedImagePaths: string[] = [];
      let responseText = 'Вот отредактированное изображение:';

      for (const part of content.parts) {
        if (part.text) {
          responseText = part.text;
        } else if (part.inlineData && part.inlineData.data) {
          const imageBuffer = Buffer.from(part.inlineData.data, 'base64');
          const timestamp = Date.now() + generatedImagePaths.length;
          const filename = `edited_image_${timestamp}.png`;
          const filepath = path.join(generatedImagesDir, filename);
          
          fs.writeFileSync(filepath, imageBuffer);
          const imagePath = `/generated-images/${filename}`;
          generatedImagePaths.push(imagePath);
          console.log(`💾 Edited image saved: ${imagePath}`);
        }
      }

      if (generatedImagePaths.length > 0) {
        const attachmentNames = generatedImagePaths.map(imgPath => path.basename(imgPath));
        const attachmentTypes = generatedImagePaths.map(() => 'image/png');
        
        await storage.updateMessage(aiMessage.id, {
          content: responseText,
          attachments: generatedImagePaths,
          attachmentTypes: attachmentTypes,
          attachmentNames: attachmentNames
        });

        broadcast({
          type: "message_update",
          data: {
            id: aiMessage.id,
            content: responseText,
            attachments: generatedImagePaths,
            attachmentTypes: attachmentTypes,
            attachmentNames: attachmentNames,
            isComplete: true
          },
        });
        
        console.log('✅ Image editing completed successfully');
      } else {
        await storage.updateMessage(aiMessage.id, {
          content: responseText || 'Извините, не удалось отредактировать изображение.'
        });

        broadcast({
          type: "message_update",
          data: {
            id: aiMessage.id,
            content: responseText || 'Извините, не удалось отредактировать изображение.',
            isComplete: true
          },
        });
      }
      
    } catch (error) {
      console.error('🚨 Gemini image editing error:', error);
      
      const errorMessage = await storage.createMessage({
        content: 'Извините, произошла ошибка при редактировании изображения. Попробуйте еще раз или обратитесь к администратору.',
        userId: undefined,
        isAI: true,
        isTyping: false,
        chatType: chatType || 'general',
        privateChatUserId: privateChatUserId,
      });

      broadcast({
        type: "message",
        data: { ...errorMessage, user: undefined },
      });
    }
  }

  // Function to generate image using Google Gemini
  async function generateImageWithGemini(prompt: string, chatType?: string, privateChatUserId?: string): Promise<void> {
    try {
      const apiKey = process.env.GEMINI_API_KEY || "";
      
      if (!apiKey) {
        console.error('❌ GEMINI_API_KEY not found');
        
        // Send error message
        const errorMessage = await storage.createMessage({
          content: 'Извините, но генерация изображений сейчас недоступна. Обратитесь к администратору для настройки API ключа Gemini.',
          userId: undefined,
          isAI: true,
          isTyping: false,
          chatType: chatType || 'general',
          privateChatUserId: privateChatUserId,
        });
        
        broadcast({
          type: "message",
          data: { ...errorMessage, user: undefined },
        });
        return;
      }

      console.log(`🎨 Generating image with Gemini: "${prompt}"`);
      
      // Create AI message placeholder for image generation
      const aiMessage = await storage.createMessage({
        content: '🎨 Генерирую изображение...',
        userId: undefined,
        isAI: true,
        isTyping: false,
        chatType: chatType || 'general',
        privateChatUserId: privateChatUserId,
      });

      // Broadcast loading message
      broadcast({
        type: "message",
        data: { ...aiMessage, user: undefined },
      });

      // Generate image using new Google GenAI library
      const result = await genAI.models.generateContent({
        model: "gemini-2.0-flash-preview-image-generation",
        contents: [{
          role: "user",
          parts: [{ text: prompt }]
        }],
        config: {
          responseModalities: [Modality.TEXT, Modality.IMAGE]
        }
      });

      console.log('📥 Gemini response received');
      
      const candidates = result.candidates;
      if (!candidates || candidates.length === 0) {
        throw new Error('No candidates returned from Gemini');
      }

      const content = candidates[0].content;
      if (!content || !content.parts) {
        throw new Error('No content parts in response');
      }

      const generatedImagePaths: string[] = [];
      let responseText = 'Вот сгенерированные изображения:';

      // Process response parts for both text and images
      for (const part of content.parts) {
        if (part.text) {
          responseText = part.text;
        } else if (part.inlineData && part.inlineData.data) {
          // Save generated image
          const imageBuffer = Buffer.from(part.inlineData.data, 'base64');
          const timestamp = Date.now() + generatedImagePaths.length; // Add index to avoid name collisions
          const filename = `generated_image_${timestamp}.png`;
          const filepath = path.join(generatedImagesDir, filename);
          
          fs.writeFileSync(filepath, imageBuffer);
          const imagePath = `/generated-images/${filename}`;
          generatedImagePaths.push(imagePath);
          console.log(`💾 Image saved: ${imagePath}`);
        }
      }

      // Update message with result
      if (generatedImagePaths.length > 0) {
        const attachmentNames = generatedImagePaths.map(imgPath => path.basename(imgPath));
        const attachmentTypes = generatedImagePaths.map(() => 'image/png');
        
        await storage.updateMessage(aiMessage.id, {
          content: responseText,
          attachments: generatedImagePaths,
          attachmentTypes: attachmentTypes,
          attachmentNames: attachmentNames
        });

        // Broadcast final message with all images
        broadcast({
          type: "message_update",
          data: {
            id: aiMessage.id,
            content: responseText,
            attachments: generatedImagePaths,
            attachmentTypes: attachmentTypes,
            attachmentNames: attachmentNames,
            isComplete: true
          },
        });
        
        console.log('✅ Image generation completed successfully');
      } else {
        // No image generated, update with text response
        await storage.updateMessage(aiMessage.id, {
          content: responseText || 'Извините, не удалось сгенерировать изображение.'
        });

        broadcast({
          type: "message_update",
          data: {
            id: aiMessage.id,
            content: responseText || 'Извините, не удалось сгенерировать изображение.',
            isComplete: true
          },
        });
      }
      
    } catch (error) {
      console.error('🚨 Gemini image generation error:', error);
      
      // Send error message
      const errorMessage = await storage.createMessage({
        content: 'Извините, произошла ошибка при генерации изображения. Попробуйте еще раз или обратитесь к администратору.',
        userId: undefined,
        isAI: true,
        isTyping: false,
        chatType: chatType || 'general',
        privateChatUserId: privateChatUserId,
      });
      
      broadcast({
        type: "message",
        data: { ...errorMessage, user: undefined },
      });
    }
  }

  return httpServer;
}
