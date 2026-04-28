import React from 'react';
import { View, Text, StyleSheet } from 'react-native';
import { LinearGradient } from 'expo-linear-gradient';
import { useTheme } from '@/hooks/useTheme';
import type { EmotionalState } from '@/types';

interface DayMessageProps {
  text: string;
  subtext?: string;
  emotionalState: EmotionalState;
}

const GRADIENT_MAP: Record<EmotionalState, [string, string]> = {
  motivated: ['#7C3AED', '#6366F1'],
  calm: ['#0EA5E9', '#6366F1'],
  stressed: ['#7C3AED', '#EC4899'],
  pressured: ['#EC4899', '#F59E0B'],
  unmotivated: ['#6366F1', '#8B5CF6'],
};

export const DayMessage = ({ text, subtext, emotionalState }: DayMessageProps) => {
  const { isDark } = useTheme();
  const gradient = GRADIENT_MAP[emotionalState];

  return (
    <LinearGradient
      colors={gradient}
      start={{ x: 0, y: 0 }}
      end={{ x: 1, y: 1 }}
      style={styles.container}
    >
      <Text style={styles.quote}>"</Text>
      <Text style={styles.text}>{text}</Text>
      {subtext && <Text style={styles.subtext}>{subtext}</Text>}
    </LinearGradient>
  );
};

const styles = StyleSheet.create({
  container: {
    borderRadius: 20,
    padding: 24,
    marginBottom: 4,
    overflow: 'hidden',
  },
  quote: {
    fontSize: 40,
    color: 'rgba(255,255,255,0.3)',
    fontWeight: '800',
    lineHeight: 36,
    marginBottom: 4,
  },
  text: {
    fontSize: 17,
    fontWeight: '600',
    color: '#fff',
    lineHeight: 26,
    letterSpacing: 0.1,
  },
  subtext: {
    fontSize: 13,
    color: 'rgba(255,255,255,0.75)',
    marginTop: 8,
    fontWeight: '400',
  },
});
