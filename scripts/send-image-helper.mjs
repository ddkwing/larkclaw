/**
 * Helper functions for sending images to Lark
 */

import fs from 'node:fs';
import { createReadStream } from 'node:fs';
import FormData from 'form-data';
import fetch from 'node-fetch';

/**
 * Upload image to Lark and get image_key
 * @param {string} filePath - Local file path
 * @param {string} token - Tenant access token
 * @returns {Promise<string>} image_key
 */
export async function uploadImage(filePath, token) {
  // Check file exists
  if (!fs.existsSync(filePath)) {
    throw new Error(`File not found: ${filePath}`);
  }

  const formData = new FormData();
  formData.append('image_type', 'message');
  formData.append('image', createReadStream(filePath));

  const response = await fetch('https://open.larksuite.com/open-apis/im/v1/images', {
    method: 'POST',
    headers: {
      'Authorization': `Bearer ${token}`,
      ...formData.getHeaders()
    },
    body: formData
  });

  const data = await response.json();
  
  if (data.code !== 0) {
    throw new Error(`Upload failed: ${data.msg || 'Unknown error'}`);
  }

  return data.data.image_key;
}

/**
 * Parse MEDIA: tags from message
 * @param {string} content - Message content
 * @returns {{text: string, mediaPath: string | null}}
 */
export function parseMedia(content) {
  const mediaRegex = /MEDIA:([^\s]+)/;
  const match = content.match(mediaRegex);
  
  if (match) {
    const mediaPath = match[1];
    const text = content.replace(mediaRegex, '').trim();
    return { text, mediaPath };
  }
  
  return { text: content, mediaPath: null };
}
