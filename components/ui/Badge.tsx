import React from 'react';
import { View, Text, StyleSheet, ViewStyle } from 'react-native';

interface BadgeProps {
  label: string;
  color?: string;
  bg?: string;
  style?: ViewStyle;
  size?: 'sm' | 'md';
}

export const Badge = ({ label, color = '#8B5CF6', bg, style, size = 'md' }: BadgeProps) => {
  const background = bg ?? `${color}20`;
  return (
    <View style={[styles.badge, { backgroundColor: background }, size === 'sm' && styles.sm, style]}>
      <Text style={[styles.text, { color }, size === 'sm' && styles.smText]}>{label}</Text>
    </View>
  );
};

const styles = StyleSheet.create({
  badge: {
    paddingHorizontal: 10,
    paddingVertical: 4,
    borderRadius: 20,
    alignSelf: 'flex-start',
  },
  sm: {
    paddingHorizontal: 7,
    paddingVertical: 2,
  },
  text: {
    fontSize: 12,
    fontWeight: '600',
    letterSpacing: 0.3,
  },
  smText: {
    fontSize: 10,
  },
});
