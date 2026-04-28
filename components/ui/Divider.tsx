import React from 'react';
import { View, StyleSheet, ViewStyle } from 'react-native';
import { useTheme } from '@/hooks/useTheme';

export const Divider = ({ style }: { style?: ViewStyle }) => {
  const { colors } = useTheme();
  return <View style={[styles.divider, { backgroundColor: colors.border }, style]} />;
};

const styles = StyleSheet.create({
  divider: { height: 1, width: '100%' },
});
